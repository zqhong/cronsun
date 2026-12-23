package event

import (
	"sync"
	"testing"

	. "github.com/smartystreets/goconvey/convey"
)

func TestEvent(t *testing.T) {
	i := []int{}
	f := func(s any) {
		i = append(i, 1)
	}
	f2 := func(s any) {
		i = append(i, 2)
		i = append(i, 3)
	}

	Convey("events package test", t, func() {
		Convey("init events package should be success", func() {
			So(len(i), ShouldEqual, 0)
			So(len(Events[EXIT]), ShouldEqual, 0)
		})

		Convey("empty events execute Off function should not be success", func() {
			So(Off(EXIT, f), ShouldNotBeNil)
		})

		Convey("multi execute On function for a function should not be success", func() {
			So(On(EXIT, f), ShouldBeNil)
			So(On(EXIT, f), ShouldNotBeNil)
		})

		Convey("execute Emit function should be success", func() {
			Emit(EXIT, nil)
			So(len(i), ShouldEqual, 1)
		})

		Convey("events package should be work", func() {
			So(On(EXIT, f2), ShouldBeNil)
			So(len(Events[EXIT]), ShouldEqual, 2)
			So(len(i), ShouldEqual, 1)

			So(Off(EXIT, f), ShouldBeNil)
			So(len(Events[EXIT]), ShouldEqual, 1)
		})
	})
}

func TestEventConcurrentAccess(t *testing.T) {
	// 清理前序用例遗留的全局事件处理器，避免并发 EmitAll 触发其非线程安全状态。
	_ = OffAll(EXIT)
	const name = "concurrent-test"
	t.Cleanup(func() { _ = OffAll(name) })
	var wg sync.WaitGroup
	for range 20 {
		wg.Add(4)
		go func() {
			defer wg.Done()
			_ = On(name, func(any) {})
		}()
		go func() {
			defer wg.Done()
			Emit(name, nil)
		}()
		go func() {
			defer wg.Done()
			_ = OffAll("concurrent-temp")
		}()
		go func() {
			defer wg.Done()
			EmitAll(nil)
		}()
	}
	wg.Wait()
	if err := OffAll(name); err != nil {
		t.Fatal(err)
	}
}
