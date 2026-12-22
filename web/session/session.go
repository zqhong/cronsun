package session

import (
	"bytes"
	"encoding/gob"
	"errors"
	"net/http"

	"github.com/shunfei/cronsun"
	"github.com/shunfei/cronsun/conf"
	"github.com/shunfei/cronsun/log"
	"github.com/shunfei/cronsun/utils"
	client "go.etcd.io/etcd/client/v3"
)

func init() {
	gob.Register(cronsun.Administrator)
	gob.Register(cronsun.Developer)
	gob.Register(cronsun.Reporter)
}

var Manager SessionManager
var cookieCharacters = []byte("0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ")

type SessionManager interface {
	Get(w http.ResponseWriter, r *http.Request) (*Session, error)
	Store(*Session) error
	Destroy(w http.ResponseWriter, r *http.Request)
	CleanSeesionData(id string)
}

type storeData struct {
	leaseID client.LeaseID
	Email   string
	Data    map[interface{}]interface{}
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

func NewEtcdStore(cli *cronsun.Client, conf conf.SessionConfig) *EtcdStore {
	return &EtcdStore{
		client: cli,
		conf:   conf,
	}
}

func (s *EtcdStore) Get(w http.ResponseWriter, r *http.Request) (sess *Session, err error) {
	c, err := r.Cookie(s.conf.CookieName)
	if err != nil && err != http.ErrNoCookie {
		log.Infof("get cookie err: %s", err.Error())
	} else {
		err = nil
	}

	sess = &Session{
		m: s,
		storeData: storeData{
			Data: make(map[interface{}]interface{}, 2),
		},
	}

	if c == nil {
		sess.key = utils.RandString(32, cookieCharacters...)
		c = &http.Cookie{
			Name:     s.conf.CookieName,
			Value:    sess.key,
			Path:     "/",
			HttpOnly: true,
			Secure:   false,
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

	var buffer = bytes.NewBuffer(resp.Kvs[0].Value)
	dec := gob.NewDecoder(buffer)
	err = dec.Decode(&sess.storeData)
	return
}

func (s *EtcdStore) Store(sess *Session) (err error) {
	var buffer = bytes.NewBuffer(nil)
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
