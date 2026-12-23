package cronsun

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/go-gomail/gomail"

	"github.com/shunfei/cronsun/conf"
	"github.com/shunfei/cronsun/log"
)

type Noticer interface {
	Serve()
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
}

type dialResult struct {
	sc  gomail.SendCloser
	err error
}

func NewMail(timeout time.Duration) (*Mail, error) {
	cf := conf.Get().Mail

	// qq 邮箱的 Auth 出错后， 501 命令超时 2min 才能退出
	resultCh := make(chan dialResult, 1)
	go func() {
		sc, err := cf.Dial()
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
		timer:   time.NewTimer(time.Duration(cf.Keepalive) * time.Second),
		msgChan: make(chan *Message, 8),
	}, nil
}

func (m *Mail) Serve() {
	var err error
	sm := gomail.NewMessage()
	for {
		select {
		case msg := <-m.msgChan:
			m.timer.Reset(time.Duration(m.cf.Keepalive) * time.Second)
			if !m.open {
				if m.sc, err = m.cf.Dial(); err != nil {
					log.Warnf("smtp send msg[%+v] err: %s", msg, err.Error())
					continue
				}
				m.open = true
			}

			sm.Reset()
			sm.SetHeader("From", m.cf.Username)
			sm.SetHeader("To", msg.To...)
			sm.SetHeader("Subject", msg.Subject)
			sm.SetBody("text/plain", msg.Body)
			if err := gomail.Send(m.sc, sm); err != nil {
				log.Warnf("smtp send msg[%+v] err: %s", msg, err.Error())
			}
		case <-m.timer.C:
			if m.open {
				if err = m.sc.Close(); err != nil {
					log.Warnf("close smtp server err: %s", err.Error())
				}
				m.open = false
			}
			m.timer.Reset(time.Duration(m.cf.Keepalive) * time.Second)
		}
	}
}

func (m *Mail) Send(msg *Message) {
	m.msgChan <- msg
}

type HTTPAPI struct{}

var httpAPIClient = &http.Client{Timeout: 30 * time.Second}

func (h *HTTPAPI) Serve() {}

func (h *HTTPAPI) Send(msg *Message) {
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
	go n.Serve()
	go monitorNodes(n)
	consumeNotices(n)
}

func consumeNotices(n Noticer) {
	coord := DefaultCoordinator()
	if coord == nil {
		log.Warnf("start noticer err: %s", ErrNotInitialized.Error())
		return
	}
	cursor := latestInstructionCursor(coord)
	ticker := time.NewTicker(noticerPollInterval)
	defer ticker.Stop()
	for range ticker.C {
		list, err := coord.PollInstructions(context.Background(), cursor, 200)
		if err != nil {
			log.Warnf("poll notices err: %s", err.Error())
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

func latestInstructionCursor(coord Coordinator) int64 {
	for {
		id, err := coord.LatestInstructionID(context.Background())
		if err == nil {
			return id
		}
		log.Warnf("get instruction cursor err: %s", err.Error())
		time.Sleep(time.Second)
	}
}

func monitorNodes(n Noticer) {
	ticker := time.NewTicker(nodeMonitorInterval)
	defer ticker.Stop()
	for range ticker.C {
		nodes, err := GetNodes()
		if err != nil {
			log.Warnf("list nodes err: %s", err.Error())
			continue
		}
		now := time.Now()
		for _, node := range nodes {
			if node == nil || !node.Alived || node.ExpireAt.IsZero() || node.ExpireAt.After(now) {
				continue
			}
			claimed, err := markNodeOffline(node.ID, now)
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

func markNodeOffline(id string, now time.Time) (bool, error) {
	repo := DefaultRepository()
	if repo == nil || repo.Nodes == nil {
		return false, ErrNotInitialized
	}
	return repo.Nodes.MarkOffline(context.Background(), id, now)
}
