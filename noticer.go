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

func NewMail(timeout time.Duration) (m *Mail, err error) {
	var (
		sc   gomail.SendCloser
		done = make(chan struct{})
		cf   = conf.Config.Mail
	)

	// qq 邮箱的 Auth 出错后， 501 命令超时 2min 才能退出
	go func() {
		sc, err = cf.Dial()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(timeout):
		err = errors.New("connect to smtp timeout")
	}

	if err != nil {
		return
	}

	m = &Mail{
		cf:      cf,
		open:    true,
		sc:      sc,
		timer:   time.NewTimer(time.Duration(cf.Keepalive) * time.Second),
		msgChan: make(chan *Message, 8),
	}
	return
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

func (h *HTTPAPI) Serve() {}

func (h *HTTPAPI) Send(msg *Message) {
	body, err := json.Marshal(msg)
	if err != nil {
		log.Warnf("http api send msg[%+v] err: %s", msg, err.Error())
		return
	}

	req, err := http.NewRequest(http.MethodPost, conf.Config.Mail.HTTPAPI, bytes.NewBuffer(body))
	if err != nil {
		return
	}

	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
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

func StartNoticer(n Noticer) {
	go n.Serve()
	go monitorNodes(n)

	coord := DefaultCoordinator()
	if coord == nil {
		log.Warnf("start noticer err: %s", ErrNotInitialized.Error())
		return
	}
	rch, err := coord.WatchNotices(context.Background())
	if err != nil {
		log.Warnf("watch notices err: %s", err.Error())
		return
	}
	for msg := range rch {
		if msg == nil {
			continue
		}
		if len(conf.Config.Mail.To) > 0 {
			msg.To = append(msg.To, conf.Config.Mail.To...)
		}
		n.Send(msg)
	}
}

func monitorNodes(n Noticer) {
	rch, err := WatchNode(context.Background())
	if err != nil {
		log.Errorf("watch node err: %s", err.Error())
		return
	}

	for ev := range rch {
		if ev.Type != EventDelete {
			continue
		}
		id := ev.ID
		log.Errorf("cronnode DELETE event detected, node UUID: %s", id)

		node, err := GetNodesByID(id)
		if err != nil {
			log.Warnf("failed to fetch node[%s] from node store: %s", id, err.Error())
			continue
		}

		if node.Alived {
			if claimer, ok := DefaultCoordinator().(NodeOfflineAlertClaimer); ok {
				claimed, err := claimer.ClaimNodeOffline(context.Background(), id)
				if err != nil {
					log.Warnf("claim node[%s] offline alert err: %s", id, err.Error())
				} else if !claimed {
					continue
				}
			}
			n.Send(&Message{
				Subject: fmt.Sprintf("[Cronsun Warning] Node[%s] break away cluster at %s",
					node.Hostname, time.Now().Format(time.RFC3339)),
				Body: fmt.Sprintf("Cronsun Node breaked away cluster, this might happened when node crash or network problems.\nUUID: %s\nHostname: %s\nIP: %s\n", id, node.Hostname, node.IP),
				To:   conf.Config.Mail.To,
			})
		}
	}
}
