package cronsun

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"

	"github.com/go-gomail/gomail"

	"github.com/shunfei/cronsun/conf"
	"github.com/shunfei/cronsun/log"
)

type Noticer interface {
	Serve(ctx context.Context)
	Send(*Message)
}

type Message struct {
	Subject string   `json:"Subject"`
	Body    string   `json:"Body"`
	To      []string `json:"To"`
}

type Mail struct {
	cf      *conf.MailConf
	open    bool
	sc      gomail.SendCloser
	timer   *time.Timer
	msgChan chan *Message
	dial    func() (gomail.SendCloser, error)
	send    func(gomail.Sender, *gomail.Message) error
}

type dialResult struct {
	sc  gomail.SendCloser
	err error
}

func mailKeepalive(cf *conf.MailConf) time.Duration {
	if cf == nil || cf.Keepalive <= 0 {
		return 30 * time.Second
	}
	return time.Duration(cf.Keepalive) * time.Second
}

func resetTimer(timer *time.Timer, d time.Duration) {
	if timer == nil {
		return
	}
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
	timer.Reset(d)
}

func NewMail(timeout time.Duration) (*Mail, error) {
	cf := conf.Get().Mail
	if cf == nil || cf.Dialer == nil {
		return nil, errors.New("mail config is required")
	}
	return newMailWith(timeout, cf, cf.Dial)
}

func newMailWith(timeout time.Duration, cf *conf.MailConf, dial func() (gomail.SendCloser, error)) (*Mail, error) {
	// qq 邮箱的 Auth 出错后， 501 命令超时 2min 才能退出
	resultCh := make(chan dialResult, 1)
	go func() {
		sc, err := dial()
		resultCh <- dialResult{sc: sc, err: err}
	}()

	var sc gomail.SendCloser
	var err error
	select {
	case res := <-resultCh:
		sc, err = res.sc, res.err
	case <-time.After(timeout):
		// 超时后继续回收迟到的连接，避免泄漏。
		go func() {
			if res := <-resultCh; res.sc != nil {
				_ = res.sc.Close()
			}
		}()
		err = errors.New("connect to smtp timeout")
	}
	if err != nil {
		return nil, err
	}

	return &Mail{
		cf:      cf,
		open:    true,
		sc:      sc,
		timer:   time.NewTimer(mailKeepalive(cf)),
		msgChan: make(chan *Message, 8),
		dial:    dial,
		send:    func(s gomail.Sender, m *gomail.Message) error { return gomail.Send(s, m) },
	}, nil
}

func (m *Mail) closeConn() {
	if m.sc != nil {
		if err := m.sc.Close(); err != nil {
			log.Warnf("close smtp server err: %s", err.Error())
		}
	}
	m.sc = nil
	m.open = false
}

func (m *Mail) connect() bool {
	if m.sc != nil {
		return true
	}
	if m.dial == nil {
		return false
	}
	sc, err := m.dial()
	if err != nil {
		log.Warnf("connect smtp server err: %s", err.Error())
		return false
	}
	m.sc = sc
	m.open = true
	return true
}

func (m *Mail) username() string {
	if m.cf == nil || m.cf.Dialer == nil {
		return ""
	}
	return m.cf.Username
}

func (m *Mail) fillMessage(sm *gomail.Message, msg *Message) {
	sm.Reset()
	sm.SetHeader("From", m.username())
	sm.SetHeader("To", msg.To...)
	sm.SetHeader("Subject", msg.Subject)
	sm.SetBody("text/plain", msg.Body)
}

func (m *Mail) Serve(ctx context.Context) {
	if m.timer == nil {
		m.timer = time.NewTimer(mailKeepalive(m.cf))
	}
	defer m.timer.Stop()
	defer m.closeConn()

	sm := gomail.NewMessage()
	keepalive := mailKeepalive(m.cf)
	send := m.send
	if send == nil {
		send = func(s gomail.Sender, msg *gomail.Message) error { return gomail.Send(s, msg) }
	}
	for {
		select {
		case <-ctx.Done():
			return
		case msg := <-m.msgChan:
			if msg == nil {
				continue
			}
			if len(msg.To) == 0 {
				log.Warnf("skip mail msg without recipients: %+v", msg)
				continue
			}
			resetTimer(m.timer, keepalive)
			if !m.connect() {
				continue
			}
			m.fillMessage(sm, msg)
			if err := send(m.sc, sm); err != nil {
				log.Warnf("smtp send msg[%+v] err: %s, try reconnect", msg, err.Error())
				m.closeConn()
				if !m.connect() {
					continue
				}
				resetTimer(m.timer, keepalive)
				m.fillMessage(sm, msg)
				if err := send(m.sc, sm); err != nil {
					log.Warnf("smtp resend msg[%+v] err: %s", msg, err.Error())
					m.closeConn()
				}
			}
		case <-m.timer.C:
			m.closeConn()
		}
	}
}

func (m *Mail) Send(msg *Message) {
	if msg == nil || m.msgChan == nil {
		return
	}
	select {
	case m.msgChan <- msg:
	default:
		log.Warnf("mail msg queue full, drop msg[%+v]", msg)
	}
}

type HTTPAPI struct{}

var httpAPIClient = &http.Client{Timeout: 30 * time.Second}

func (h *HTTPAPI) Serve(ctx context.Context) {}

func (h *HTTPAPI) Send(msg *Message) {
	if msg == nil {
		return
	}
	body, err := json.Marshal(msg)
	if err != nil {
		log.Warnf("http api send msg[%+v] err: %s", msg, err.Error())
		return
	}

	mailCfg := conf.Get().Mail
	if mailCfg == nil {
		log.Warnf("http api send msg[%+v] err: mail config is nil", msg)
		return
	}
	req, err := http.NewRequest(http.MethodPost, mailCfg.HTTPAPI, bytes.NewBuffer(body))
	if err != nil {
		log.Warnf("http api send msg[%+v] err: %s", msg, err.Error())
		return
	}

	req.Header.Set("Content-Type", "application/json")
	resp, err := httpAPIClient.Do(req)
	if err != nil {
		log.Warnf("http api send msg[%+v] err: %s", msg, err.Error())
		return
	}
	defer func() {
		_ = resp.Body.Close()
	}()

	if resp.StatusCode == http.StatusOK {
		return
	}

	data, err := io.ReadAll(resp.Body)
	if err != nil {
		log.Warnf("http api send msg[%+v] err: %s", msg, err.Error())
		return
	}
	log.Warnf("http api send msg[%+v] err: %s", msg, string(data))
}

var (
	noticerPollInterval = time.Second
	nodeMonitorInterval = time.Second
)

func StartNoticer(n Noticer) {
	StartNoticerContext(context.Background(), n)
}

// StartNoticerContext 启动通知消费与节点离线监控，ctx 取消后等待所有后台协程退出。
func StartNoticerContext(ctx context.Context, n Noticer) {
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		n.Serve(ctx)
	}()
	go func() {
		defer wg.Done()
		monitorNodes(ctx, n)
	}()
	consumeNotices(ctx, n)
	wg.Wait()
}

func consumeNotices(ctx context.Context, n Noticer) {
	coord := DefaultCoordinator()
	if coord == nil {
		log.Warnf("start noticer err: %s", ErrNotInitialized.Error())
		return
	}
	cursor := latestInstructionCursor(ctx, coord)
	if ctx.Err() != nil {
		return
	}
	ticker := time.NewTicker(noticerPollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		list, err := coord.PollInstructions(ctx, cursor, 200)
		if err != nil {
			if ctx.Err() == nil {
				log.Warnf("poll notices err: %s", err.Error())
			}
			continue
		}
		for _, ins := range list {
			cursor = ins.ID
			if ins.Kind != InstructionNotice {
				continue
			}
			msg := new(Message)
			if err := json.Unmarshal([]byte(ins.Payload), msg); err != nil {
				log.Warnf("msg[%s] umarshal err: %s", ins.Payload, err.Error())
				continue
			}
			if mailCfg := conf.Get().Mail; mailCfg != nil && len(mailCfg.To) > 0 {
				msg.To = append(msg.To, mailCfg.To...)
			}
			n.Send(msg)
		}
	}
}

func latestInstructionCursor(ctx context.Context, coord Coordinator) int64 {
	for {
		if ctx.Err() != nil {
			return 0
		}
		id, err := coord.LatestInstructionID(ctx)
		if err == nil {
			return id
		}
		log.Warnf("get instruction cursor err: %s", err.Error())
		select {
		case <-ctx.Done():
			return 0
		case <-time.After(time.Second):
		}
	}
}

func monitorNodes(ctx context.Context, n Noticer) {
	ticker := time.NewTicker(nodeMonitorInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		nodes, err := listNodesForMonitor(ctx)
		if err != nil {
			if ctx.Err() == nil {
				log.Warnf("list nodes err: %s", err.Error())
			}
			continue
		}
		now := time.Now().UTC()
		for _, node := range nodes {
			if node == nil || !node.Alived || node.ExpireAt.IsZero() || node.ExpireAt.After(now) {
				continue
			}
			claimed, err := markNodeOffline(ctx, node.ID, now)
			if err != nil {
				log.Warnf("claim node[%s] offline alert err: %s", node.ID, err.Error())
				continue
			}
			if !claimed {
				continue
			}
			log.Errorf("cronnode offline detected, node UUID: %s", node.ID)
			var to []string
			if mailCfg := conf.Get().Mail; mailCfg != nil {
				to = mailCfg.To
			}
			n.Send(&Message{
				Subject: fmt.Sprintf("[Cronsun Warning] Node[%s] break away cluster at %s",
					node.Hostname, now.Format(time.RFC3339)),
				Body: fmt.Sprintf("Cronsun Node breaked away cluster, this might happened when node crash or network problems.\nUUID: %s\nHostname: %s\nIP: %s\n", node.ID, node.Hostname, node.IP),
				To:   to,
			})
		}
	}
}

func listNodesForMonitor(ctx context.Context) ([]*Node, error) {
	repo := DefaultRepository()
	if repo == nil || repo.Nodes == nil {
		return nil, ErrNotInitialized
	}
	callCtx, cancel := context.WithTimeout(ctx, defaultDBTimeout)
	defer cancel()
	return repo.Nodes.List(callCtx)
}

func markNodeOffline(ctx context.Context, id string, now time.Time) (bool, error) {
	repo := DefaultRepository()
	if repo == nil || repo.Nodes == nil {
		return false, ErrNotInitialized
	}
	callCtx, cancel := context.WithTimeout(ctx, defaultDBTimeout)
	defer cancel()
	return repo.Nodes.MarkOffline(callCtx, id, now)
}
