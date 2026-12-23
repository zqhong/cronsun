package session

import (
	"bytes"
	"context"
	"encoding/gob"
	"errors"
	"maps"
	"net/http"
	"reflect"
	"sync"
	"time"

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
	// Renew 在登录成功后轮换会话 ID，删除旧会话存储并下发新 Cookie，防止会话固定攻击。
	Renew(w http.ResponseWriter, r *http.Request, sess *Session) error
	Store(*Session) error
	Touch(*Session) error
	Destroy(w http.ResponseWriter, r *http.Request)
	CleanSeesionData(id string)
}

type storeData struct {
	Email string
	Data  map[any]any
}

type Session struct {
	m   SessionManager
	key string
	storeData

	// original 记录上次持久化/加载时的数据快照，用于判断会话是否发生变更。
	original storeData
}

func cloneStoreData(sd storeData) storeData {
	cp := storeData{Email: sd.Email}
	if sd.Data != nil {
		cp.Data = make(map[any]any, len(sd.Data))
		maps.Copy(cp.Data, sd.Data)
	}
	return cp
}

// Dirty 返回会话内容相对上次加载/保存是否发生变化。
func (s *Session) Dirty() bool {
	return !reflect.DeepEqual(s.storeData, s.original)
}

func (s *Session) markClean() {
	s.original = cloneStoreData(s.storeData)
}

func (s *Session) ID() string {
	return s.key
}

// Discard 清空本地会话数据并标记为干净，确保登录状态失效后不会被统一持久化写回空会话记录。
func (s *Session) Discard() {
	s.storeData = storeData{Data: make(map[any]any, 2)}
	s.markClean()
}

func (s *Session) Store() error {
	if err := s.m.Store(s); err != nil {
		log.Errorf("Failed to store session[%s]: %s", s.key, err.Error())
		return err
	}
	s.markClean()
	return nil
}

// Touch 为已存在的会话滑动续期，不会重建已被删除的会话。
func (s *Session) Touch() error {
	if err := s.m.Touch(s); err != nil {
		log.Errorf("Failed to touch session[%s]: %s", s.key, err.Error())
		return err
	}
	return nil
}

// Manager 基于 SessionStore 实现会话的读取、保存与过期。
type StoreManager struct {
	store cronsun.SessionStore
	conf  conf.SessionConfig

	touchMu   sync.Mutex
	lastTouch map[string]time.Time
}

func NewManager(store cronsun.SessionStore, cfg conf.SessionConfig) *StoreManager {
	return &StoreManager{
		store:     store,
		conf:      cfg,
		lastTouch: make(map[string]time.Time),
	}
}

func validSessionKey(key string) bool {
	if len(key) != 32 {
		return false
	}
	for i := range len(key) {
		if bytes.IndexByte(cookieCharacters, key[i]) < 0 {
			return false
		}
	}
	return true
}

func (s *StoreManager) Get(w http.ResponseWriter, r *http.Request) (sess *Session, err error) {
	c, err := r.Cookie(s.conf.CookieName)
	if err != nil && !errors.Is(err, http.ErrNoCookie) {
		log.Infof("get cookie err: %s", err.Error())
	} else {
		err = nil
	}
	if c != nil && !validSessionKey(c.Value) {
		c = nil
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
		sess.markClean()

		return
	}

	sess.key = c.Value
	if s.store == nil {
		sess.markClean()
		return sess, cronsun.ErrNotInitialized
	}

	data, err := s.store.Get(context.Background(), s.storeKey(c.Value))
	if err != nil {
		if errors.Is(err, cronsun.ErrNotFound) {
			sess.markClean()
			return sess, nil
		}
		return nil, err
	}

	dec := gob.NewDecoder(bytes.NewBuffer(data))
	if err := dec.Decode(&sess.storeData); err != nil {
		return nil, err
	}
	if sess.Data == nil {
		sess.Data = make(map[any]any, 2)
	}
	sess.markClean()
	return sess, nil
}

// Renew 为登录后的会话生成新 ID，删除旧会话记录并覆盖响应 Cookie。
func (s *StoreManager) Renew(w http.ResponseWriter, r *http.Request, sess *Session) error {
	if s == nil || sess == nil {
		return errors.New("invalid session")
	}
	if s.store == nil {
		return cronsun.ErrNotInitialized
	}
	oldKey := sess.key
	if oldKey != "" {
		if err := s.store.Delete(context.Background(), s.storeKey(oldKey)); err != nil {
			return err
		}
		s.touchMu.Lock()
		delete(s.lastTouch, oldKey)
		s.touchMu.Unlock()
	}
	newKey := utils.RandString(32, cookieCharacters...)
	sess.key = newKey
	sess.storeData = storeData{Data: make(map[any]any, 2)}
	sess.markClean()

	if w != nil {
		// 丢弃本次请求早先写入的匿名会话 Cookie，避免同一响应出现旧 ID。
		w.Header().Del("Set-Cookie")
		//nolint:gosec // 兼容 HTTP 部署，仅在 TLS 直连时启用 Secure
		http.SetCookie(w, &http.Cookie{
			Name:     s.conf.CookieName,
			Value:    newKey,
			Path:     "/",
			HttpOnly: true,
			Secure:   r != nil && r.TLS != nil,
			SameSite: http.SameSiteLaxMode,
			MaxAge:   s.conf.Expiration,
		})
	}
	return nil
}

func (s *StoreManager) Store(sess *Session) (err error) {
	if s.store == nil {
		return cronsun.ErrNotInitialized
	}

	buffer := bytes.NewBuffer(nil)
	enc := gob.NewEncoder(buffer)
	err = enc.Encode(&sess.storeData)
	if err != nil {
		return
	}

	ttl := time.Duration(s.conf.Expiration) * time.Second
	if err := s.store.Put(context.Background(), s.storeKey(sess.key), buffer.Bytes(), ttl); err != nil {
		return err
	}
	// 保存已刷新过期时间，记录节流时间戳避免随后的 Touch 立即重复写库。
	now := time.Now()
	s.touchMu.Lock()
	s.lastTouch[sess.key] = now
	if len(s.lastTouch) > 1024 {
		for k, at := range s.lastTouch {
			if now.Sub(at) > 2*ttl {
				delete(s.lastTouch, k)
			}
		}
	}
	s.touchMu.Unlock()
	return nil
}

// Touch 按 TTL/4 的节流间隔滑动续期，降低每请求写库压力。
func (s *StoreManager) Touch(sess *Session) error {
	if s.store == nil {
		return cronsun.ErrNotInitialized
	}
	if sess == nil {
		return nil
	}
	ttl := time.Duration(s.conf.Expiration) * time.Second
	if ttl <= 0 {
		return nil
	}
	interval := ttl / 4
	if interval <= 0 {
		interval = time.Second
	}
	now := time.Now()

	s.touchMu.Lock()
	if last, ok := s.lastTouch[sess.key]; ok && now.Sub(last) < interval {
		s.touchMu.Unlock()
		return nil
	}
	s.touchMu.Unlock()

	updated, err := s.store.Touch(context.Background(), s.storeKey(sess.key), ttl)
	if err != nil {
		return err
	}

	s.touchMu.Lock()
	if updated {
		s.lastTouch[sess.key] = now
		if len(s.lastTouch) > 1024 {
			for k, at := range s.lastTouch {
				if now.Sub(at) > 2*ttl {
					delete(s.lastTouch, k)
				}
			}
		}
	} else {
		delete(s.lastTouch, sess.key)
	}
	s.touchMu.Unlock()
	return nil
}

func (s *StoreManager) Destroy(w http.ResponseWriter, r *http.Request) {
	c, err := r.Cookie(s.conf.CookieName)
	if err != nil || c == nil {
		return
	}
	//nolint:contextcheck // CleanSeesionData 为 SessionManager 既有接口，内部使用 Background context
	s.CleanSeesionData(c.Value)
}

func (s *StoreManager) CleanSeesionData(id string) {
	if s.store == nil {
		return
	}
	s.touchMu.Lock()
	delete(s.lastTouch, id)
	s.touchMu.Unlock()
	if err := s.store.Delete(context.Background(), s.storeKey(id)); err != nil {
		log.Errorf("Failed to remove session [%s] from store: %s", s.storeKey(id), err.Error())
	}
}

func (s *StoreManager) storeKey(key string) string {
	return s.conf.StorePrefixPath + key
}
