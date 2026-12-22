package session

import (
	"bytes"
	"encoding/gob"
	"errors"
	"net/http"

	client "go.etcd.io/etcd/client/v3"

	"github.com/shunfei/cronsun"
	"github.com/shunfei/cronsun/conf"
	"github.com/shunfei/cronsun/log"
	"github.com/shunfei/cronsun/utils"
)

func init() {
	gob.Register(cronsun.Administrator)
	gob.Register(cronsun.Developer)
	gob.Register(cronsun.Reporter)
}

var (
	Manager          SessionManager
	cookieCharacters = []byte("0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ")
)

type SessionManager interface {
	Get(w http.ResponseWriter, r *http.Request) (*Session, error)
	Store(*Session) error
	Destroy(w http.ResponseWriter, r *http.Request)
	CleanSeesionData(id string)
}

type storeData struct {
	leaseID client.LeaseID
	Email   string
	Data    map[any]any
}

type Session struct {
	m   SessionManager
	key string
	storeData
}

func (s *Session) ID() string {
	return s.key
}

func (s *Session) Store() error {
	err := s.m.Store(s)
	if err != nil {
		log.Errorf("Failed to store session[%s]: %s", s.key, err.Error())
	}
	return err
}

type EtcdStore struct {
	client *cronsun.Client
	conf   conf.SessionConfig
}

func NewEtcdStore(cli *cronsun.Client, cfg conf.SessionConfig) *EtcdStore {
	return &EtcdStore{
		client: cli,
		conf:   cfg,
	}
}

func (s *EtcdStore) Get(w http.ResponseWriter, r *http.Request) (sess *Session, err error) {
	c, err := r.Cookie(s.conf.CookieName)
	if err != nil && !errors.Is(err, http.ErrNoCookie) {
		log.Infof("get cookie err: %s", err.Error())
	} else {
		err = nil
	}

	sess = &Session{
		m:    s,
		Data: make(map[any]any, 2),
	}

	if c == nil {
		sess.key = utils.RandString(32, cookieCharacters...)
		c = &http.Cookie{ //nolint:gosec // 兼容 HTTP 部署，仅在 TLS 直连时启用 Secure
			Name:     s.conf.CookieName,
			Value:    sess.key,
			Path:     "/",
			HttpOnly: true,
			Secure:   r.TLS != nil,
			SameSite: http.SameSiteLaxMode,
			MaxAge:   s.conf.Expiration,
		}
		http.SetCookie(w, c)
		r.AddCookie(c)

		return
	}

	sess.key = c.Value
	resp, err := s.client.Get(s.storeKey(c.Value))
	if err != nil {
		return
	}

	if len(resp.Kvs) == 0 {
		return sess, nil
	}

	buffer := bytes.NewBuffer(resp.Kvs[0].Value)
	dec := gob.NewDecoder(buffer) //nolint:gosec // 会话数据来自内部 etcd，非外部不可信输入
	err = dec.Decode(&sess.storeData)
	return
}

func (s *EtcdStore) Store(sess *Session) (err error) {
	buffer := bytes.NewBuffer(nil)
	enc := gob.NewEncoder(buffer)
	err = enc.Encode(sess.storeData)
	if err != nil {
		return
	}

	if sess.leaseID == 0 {
		lresp, err := s.client.Grant(int64(s.conf.Expiration))
		if err != nil {
			return errors.New("etcd create new lease faild: " + err.Error()) // err
		}
		sess.leaseID = lresp.ID
	}

	_, err = s.client.Put(s.storeKey(sess.key), buffer.String(), client.WithLease(sess.leaseID))
	_, _ = s.client.KeepAliveOnce(sess.leaseID)
	return
}

func (s *EtcdStore) Destroy(w http.ResponseWriter, r *http.Request) {
	c, err := r.Cookie(s.conf.CookieName)
	if err != nil || c == nil {
		return
	}
	s.CleanSeesionData(c.Value)
}

func (s *EtcdStore) CleanSeesionData(id string) {
	_, err := s.client.Delete(s.storeKey(id))
	if err != nil {
		log.Errorf("Failed to remove session [%s] from etcd: %s", s.storeKey(id), err.Error())
	}
}

func (s *EtcdStore) storeKey(key string) string {
	return s.conf.StorePrefixPath + key
}
