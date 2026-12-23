package event

import (
	"fmt"
	"os"
	"os/signal"
	"reflect"
	"sync"
	"syscall"
)

const (
	EXIT = "exit"
	WAIT = "wait"
)

var (
	Events = make(map[string][]func(any), 2)
	mu     sync.RWMutex
)

func On(name string, fs ...func(any)) error {
	mu.Lock()
	defer mu.Unlock()
	evs, ok := Events[name]
	if !ok {
		evs = make([]func(any), 0, len(fs))
	}

	for _, f := range fs {
		if f == nil {
			continue
		}

		fp := reflect.ValueOf(f).Pointer()
		for i := range evs {
			if reflect.ValueOf(evs[i]).Pointer() == fp {
				return fmt.Errorf("func[%v] already exists in event[%s]", fp, name)
			}
		}
		evs = append(evs, f)
	}
	Events[name] = evs
	return nil
}

func Emit(name string, arg any) {
	mu.RLock()
	evs, ok := Events[name]
	if !ok {
		mu.RUnlock()
		return
	}
	handlers := make([]func(any), len(evs))
	copy(handlers, evs)
	mu.RUnlock()

	for _, f := range handlers {
		f(arg)
	}
}

func EmitAll(arg any) {
	mu.RLock()
	names := make([]string, 0, len(Events))
	for name := range Events {
		names = append(names, name)
	}
	groups := make([][]func(any), 0, len(names))
	for _, name := range names {
		evs := Events[name]
		handlers := make([]func(any), len(evs))
		copy(handlers, evs)
		groups = append(groups, handlers)
	}
	mu.RUnlock()

	for _, handlers := range groups {
		for _, f := range handlers {
			f(arg)
		}
	}
}

func Off(name string, f func(any)) error {
	mu.Lock()
	defer mu.Unlock()
	evs, ok := Events[name]
	if !ok || len(evs) == 0 {
		return fmt.Errorf("envet[%s] doesn't have any funcs", name)
	}

	fp := reflect.ValueOf(f).Pointer()
	for i := 0; i < len(evs); i++ {
		if reflect.ValueOf(evs[i]).Pointer() == fp {
			evs = append(evs[:i], evs[i+1:]...)
			Events[name] = evs
			return nil
		}
	}

	return fmt.Errorf("%v func dones't exist in event[%s]", fp, name)
}

func OffAll(name string) error {
	mu.Lock()
	defer mu.Unlock()
	Events[name] = nil
	return nil
}

// 等待信号
// 如果信号参数为空，则会等待常见的终止信号
// SIGINT 2 A 键盘中断（如break键被按下）
// SIGTERM 15 A 终止信号
func Wait(sig ...os.Signal) os.Signal {
	c := make(chan os.Signal, 1)
	if len(sig) == 0 {
		signal.Notify(c, syscall.SIGINT, syscall.SIGTERM)
	} else {
		signal.Notify(c, sig...)
	}
	return <-c
}
