package cronsun

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-gomail/gomail"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/shunfei/cronsun/conf"
)

type captureNoticer struct {
	msgs chan *Message
}

func newCaptureNoticer() *captureNoticer {
	return &captureNoticer{msgs: make(chan *Message, 16)}
}

func (n *captureNoticer) Serve(ctx context.Context) {
	<-ctx.Done()
}

func (n *captureNoticer) Send(msg *Message) {
	select {
	case n.msgs <- msg:
	default:
	}
}

type noticeTestCoordinator struct {
	Coordinator

	mu         sync.Mutex
	latest     int64
	notices    []Notice
	pollErrors []error
}

func (c *noticeTestCoordinator) LatestNoticeID(ctx context.Context) (int64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.latest, nil
}

func (c *noticeTestCoordinator) PollNotices(ctx context.Context, afterID int64, limit int) ([]Notice, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.pollErrors) > 0 {
		err := c.pollErrors[0]
		c.pollErrors = c.pollErrors[1:]
		return nil, err
	}
	out := make([]Notice, 0, len(c.notices))
	for _, ins := range c.notices {
		if ins.ID > afterID {
			out = append(out, ins)
		}
	}
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func installNoticeTestGlobals(t *testing.T, coord Coordinator, repo *Repository) {
	t.Helper()
	oldCoord := DefaultCoordinator()
	oldRepo := DefaultRepository()
	oldPoll := noticerPollInterval
	oldMonitor := nodeMonitorInterval
	oldMail := conf.Get().Mail
	oldClient := httpAPIClient
	SetCoordinator(coord)
	SetRepository(repo)
	t.Cleanup(func() {
		noticerPollInterval = oldPoll
		nodeMonitorInterval = oldMonitor
		conf.Get().Mail = oldMail
		httpAPIClient = oldClient
		SetCoordinator(oldCoord)
		SetRepository(oldRepo)
	})
}

func TestConsumeNoticesFiltersAndAppendsGlobalRecipients(t *testing.T) {
	coord := &noticeTestCoordinator{
		latest: 5,
		notices: []Notice{
			{ID: 3, Payload: `{"Subject":"old","Body":"old"}`},
			{ID: 6, Payload: `{"Subject":"s1","Body":"b1","To":["u1@example.com"]}`},
			{ID: 8, Payload: `{bad json`},
			{ID: 9, Payload: `{"Subject":"s2","Body":"b2","To":["u2@example.com"]}`},
		},
		pollErrors: []error{errors.New("temporary poll error")},
	}
	installNoticeTestGlobals(t, coord, &Repository{Nodes: &noticeTestNodeStore{}})
	conf.Get().Mail = &conf.MailConf{To: []string{"global@example.com"}}
	noticerPollInterval = 5 * time.Millisecond

	n := newCaptureNoticer()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		consumeNotices(ctx, n)
	}()

	var got []*Message
	for len(got) < 2 {
		select {
		case msg := <-n.msgs:
			got = append(got, msg)
		case <-time.After(2 * time.Second):
			t.Fatalf("timeout waiting notices, got %d", len(got))
		}
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("consumeNotices did not stop on cancel")
	}

	require.Len(t, got, 2)
	// 顺序与 ID 升序一致，且 ID 3 不应被消费（初始游标为 5）
	assert.Equal(t, "s1", got[0].Subject)
	assert.Equal(t, []string{"u1@example.com", "global@example.com"}, got[0].To)
	assert.Equal(t, "s2", got[1].Subject)
	assert.Equal(t, []string{"u2@example.com", "global@example.com"}, got[1].To)
}

type noticeTestNodeStore struct {
	NodeStore

	mu         sync.Mutex
	nodes      []*Node
	markResult []bool
	markCalls  int
}

func (s *noticeTestNodeStore) List(ctx context.Context) ([]*Node, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*Node, 0, len(s.nodes))
	for _, n := range s.nodes {
		cp := *n
		out = append(out, &cp)
	}
	return out, nil
}

func (s *noticeTestNodeStore) MarkOffline(ctx context.Context, id string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.markCalls++
	if len(s.markResult) == 0 {
		return false, nil
	}
	res := s.markResult[0]
	if len(s.markResult) > 1 {
		s.markResult = s.markResult[1:]
	}
	return res, nil
}

func (s *noticeTestNodeStore) ListExpired(ctx context.Context) ([]*Node, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now().UTC()
	out := make([]*Node, 0, len(s.nodes))
	for _, n := range s.nodes {
		if !n.Alived || n.ExpireAt.IsZero() || n.ExpireAt.After(now) {
			continue
		}
		cp := *n
		out = append(out, &cp)
	}
	return out, nil
}

func TestMonitorNodesAlertsOncePerOfflineNode(t *testing.T) {
	expired := time.Now().UTC().Add(-time.Minute)
	store := &noticeTestNodeStore{
		nodes: []*Node{
			{ID: "n1", Hostname: "host1", IP: "10.0.0.1", Alived: true, ExpireAt: expired},
			{ID: "n2", Hostname: "host2", IP: "10.0.0.2", Alived: true, ExpireAt: time.Now().UTC().Add(time.Minute)},
			{ID: "n3", Hostname: "host3", IP: "10.0.0.3", Alived: false, ExpireAt: expired},
		},
		markResult: []bool{true, false},
	}
	installNoticeTestGlobals(t, &noticeTestCoordinator{}, &Repository{Nodes: store})
	conf.Get().Mail = &conf.MailConf{To: []string{"ops@example.com"}}
	nodeMonitorInterval = 5 * time.Millisecond

	n := newCaptureNoticer()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		monitorNodes(ctx, n)
	}()

	var msg *Message
	select {
	case msg = <-n.msgs:
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting offline alert")
	}

	time.Sleep(30 * time.Millisecond)
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("monitorNodes did not stop on cancel")
	}

	assert.Empty(t, n.msgs, "MarkOffline 去重后同一节点只应告警一次")
	require.NotNil(t, msg)
	assert.Contains(t, msg.Subject, "host1")
	assert.Contains(t, msg.Body, "n1")
	assert.Equal(t, []string{"ops@example.com"}, msg.To)
	store.mu.Lock()
	assert.GreaterOrEqual(t, store.markCalls, 2)
	store.mu.Unlock()
}

func TestStartNoticerContextStops(t *testing.T) {
	coord := &noticeTestCoordinator{}
	installNoticeTestGlobals(t, coord, &Repository{Nodes: &noticeTestNodeStore{}})
	noticerPollInterval = 5 * time.Millisecond
	nodeMonitorInterval = 5 * time.Millisecond

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		StartNoticerContext(ctx, newCaptureNoticer())
	}()
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("StartNoticerContext did not return after cancel")
	}
}

type fakeSendCloser struct {
	closed atomic.Bool
}

func (f *fakeSendCloser) Send(from string, to []string, msg io.WriterTo) error { return nil }
func (f *fakeSendCloser) Close() error {
	f.closed.Store(true)
	return nil
}

func TestMailServeReconnectsAndRetriesAfterSendError(t *testing.T) {
	sc1, sc2 := &fakeSendCloser{}, &fakeSendCloser{}
	var dials atomic.Int32
	m := &Mail{
		cf:      &conf.MailConf{Keepalive: 60},
		msgChan: make(chan *Message, 4),
		dial: func() (gomail.SendCloser, error) {
			if dials.Add(1) == 1 {
				return sc1, nil
			}
			return sc2, nil
		},
	}
	var sends atomic.Int32
	m.send = func(s gomail.Sender, msg *gomail.Message) error {
		sends.Add(1)
		if s == sc1 {
			return errors.New("broken pipe")
		}
		return nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		m.Serve(ctx)
	}()

	m.Send(&Message{Subject: "s", Body: "b", To: []string{"a@b.c"}})
	require.Eventually(t, func() bool {
		return !sc1.closed.Load() == false && dials.Load() == 2 && sends.Load() == 2
	}, time.Second, 5*time.Millisecond)
	assert.True(t, sc1.closed.Load(), "发送失败后旧连接应被关闭")
	assert.False(t, sc2.closed.Load(), "重连后的新连接保持打开")

	// 新连接可继续正常发送
	m.Send(&Message{Subject: "s2", Body: "b2", To: []string{"a@b.c"}})
	require.Eventually(t, func() bool { return sends.Load() == 3 }, time.Second, 5*time.Millisecond)

	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Mail.Serve did not stop on cancel")
	}
	assert.True(t, sc2.closed.Load(), "退出时应关闭连接")
}

func TestMailServeSkipsEmptyRecipients(t *testing.T) {
	sc := &fakeSendCloser{}
	var dials, sends atomic.Int32
	m := &Mail{
		cf:      &conf.MailConf{Keepalive: 60},
		msgChan: make(chan *Message, 2),
		dial: func() (gomail.SendCloser, error) {
			dials.Add(1)
			return sc, nil
		},
	}
	m.send = func(s gomail.Sender, msg *gomail.Message) error {
		sends.Add(1)
		return nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		m.Serve(ctx)
	}()

	m.Send(&Message{Subject: "empty", Body: "no-recipients"})
	m.Send(&Message{Subject: "valid", Body: "ok", To: []string{"a@b.c"}})
	require.Eventually(t, func() bool { return sends.Load() == 1 }, time.Second, 5*time.Millisecond)
	time.Sleep(20 * time.Millisecond)
	assert.Equal(t, int32(1), dials.Load(), "空收件人不应触发 SMTP 连接")
	assert.Equal(t, int32(1), sends.Load(), "只应发送有收件人的邮件")

	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Mail.Serve did not stop on cancel")
	}
}

func TestMailServeClosesIdleConnectionAfterKeepalive(t *testing.T) {
	sc := &fakeSendCloser{}
	m := &Mail{
		cf:      &conf.MailConf{Keepalive: 60},
		open:    true,
		sc:      sc,
		timer:   time.NewTimer(20 * time.Millisecond),
		msgChan: make(chan *Message, 1),
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		m.Serve(ctx)
	}()
	require.Eventually(t, func() bool { return sc.closed.Load() }, time.Second, 5*time.Millisecond)
	cancel()
	<-done
}

func TestMailSendDoesNotBlockWhenQueueFull(t *testing.T) {
	m := &Mail{msgChan: make(chan *Message, 1)}
	m.Send(&Message{Subject: "first"})
	done := make(chan struct{})
	go func() {
		// 队列已满时直接丢弃并告警，不阻塞调用方
		m.Send(&Message{Subject: "second"})
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(100 * time.Millisecond):
		t.Fatal("Send blocked on full queue")
	}
	assert.Equal(t, "first", (<-m.msgChan).Subject)
}

func TestNewMailTimeoutReclaimsLateConnection(t *testing.T) {
	sc := &fakeSendCloser{}
	unblock := make(chan struct{})
	dialStarted := make(chan struct{})
	_, err := newMailWith(30*time.Millisecond, &conf.MailConf{Keepalive: 60}, func() (gomail.SendCloser, error) {
		close(dialStarted)
		<-unblock
		return sc, nil
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "timeout")
	<-dialStarted
	close(unblock)
	require.Eventually(t, func() bool { return sc.closed.Load() }, time.Second, 5*time.Millisecond,
		"超时后迟到的连接应被回收关闭")
}

func TestNewMailRequiresMailConfig(t *testing.T) {
	oldMail := conf.Get().Mail
	conf.Get().Mail = nil
	t.Cleanup(func() { conf.Get().Mail = oldMail })
	_, err := NewMail(time.Second)
	require.Error(t, err)
}

func TestHTTPAPISend(t *testing.T) {
	t.Run("success", func(t *testing.T) {
		var got Message
		var method, contentType string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			method = r.Method
			contentType = r.Header.Get("Content-Type")
			require.NoError(t, json.NewDecoder(r.Body).Decode(&got))
			w.WriteHeader(http.StatusOK)
		}))
		defer srv.Close()
		installNoticeTestGlobals(t, nil, nil)
		conf.Get().Mail = &conf.MailConf{HTTPAPI: srv.URL}

		(&HTTPAPI{}).Send(&Message{Subject: "s", Body: "b", To: []string{"a@b.c"}})
		assert.Equal(t, http.MethodPost, method)
		assert.Equal(t, "application/json", contentType)
		assert.Equal(t, "s", got.Subject)
		assert.Equal(t, []string{"a@b.c"}, got.To)
	})

	t.Run("non-200 status does not panic", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "boom", http.StatusInternalServerError)
		}))
		defer srv.Close()
		installNoticeTestGlobals(t, nil, nil)
		conf.Get().Mail = &conf.MailConf{HTTPAPI: srv.URL}
		assert.NotPanics(t, func() {
			(&HTTPAPI{}).Send(&Message{Subject: "s"})
		})
	})

	t.Run("nil mail config and bad url", func(t *testing.T) {
		installNoticeTestGlobals(t, nil, nil)
		conf.Get().Mail = nil
		assert.NotPanics(t, func() { (&HTTPAPI{}).Send(&Message{Subject: "s"}) })
		conf.Get().Mail = &conf.MailConf{HTTPAPI: "://bad-url"}
		assert.NotPanics(t, func() { (&HTTPAPI{}).Send(&Message{Subject: "s"}) })
	})

	t.Run("timeout", func(t *testing.T) {
		release := make(chan struct{})
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			<-release
		}))
		defer func() {
			close(release)
			srv.Close()
		}()
		installNoticeTestGlobals(t, nil, nil)
		httpAPIClient = &http.Client{Timeout: 30 * time.Millisecond}
		conf.Get().Mail = &conf.MailConf{HTTPAPI: srv.URL}
		done := make(chan struct{})
		go func() {
			(&HTTPAPI{}).Send(&Message{Subject: "s"})
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("HTTPAPI.Send did not respect timeout")
		}
	})

	t.Run("serve no-op", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		(&HTTPAPI{}).Serve(ctx)
	})
}
