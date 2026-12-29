//go:build linux

package redcon

import (
	"sync"
	"syscall"
)

const watcherWakeID = -1

// connWatcher watches client sockets with a single shared epoll instance and
// cancels the connection context as soon as the peer closes or resets the
// connection. It only subscribes to close/error events, so it never consumes
// data from the socket.
type connWatcher struct {
	epfd   int
	wakeR  int
	wakeW  int
	mu     sync.Mutex
	conns  map[int32]*conn
	nextID int32
	// stopped guards against add/remove racing with close.
	stopped bool
	done    chan struct{}
	wg      sync.WaitGroup
}

func newConnWatcher() *connWatcher {
	epfd, err := syscall.EpollCreate1(syscall.EPOLL_CLOEXEC)
	if err != nil {
		return nil
	}
	var p [2]int
	if err := syscall.Pipe(p[:]); err != nil {
		_ = syscall.Close(epfd)
		return nil
	}
	w := &connWatcher{
		epfd:  epfd,
		wakeR: p[0],
		wakeW: p[1],
		conns: make(map[int32]*conn),
		done:  make(chan struct{}),
	}
	ev := &syscall.EpollEvent{Events: syscall.EPOLLIN, Fd: watcherWakeID}
	if err := syscall.EpollCtl(epfd, syscall.EPOLL_CTL_ADD, w.wakeR, ev); err != nil {
		_ = syscall.Close(epfd)
		_ = syscall.Close(p[0])
		_ = syscall.Close(p[1])
		return nil
	}
	w.wg.Add(1)
	go w.run()
	return w
}

func (w *connWatcher) add(c *conn) {
	if w == nil {
		return
	}
	sc, ok := c.conn.(syscall.Conn)
	if !ok {
		return
	}
	raw, err := sc.SyscallConn()
	if err != nil {
		return
	}
	w.mu.Lock()
	if w.stopped {
		w.mu.Unlock()
		return
	}
	w.nextID++
	if w.nextID <= 0 {
		w.nextID = 1
	}
	id := w.nextID
	w.conns[id] = c
	w.mu.Unlock()

	// EPOLLONESHOT: 断连事件只需通知一次，避免 fd 关闭前水平触发重复上报导致空转
	ev := &syscall.EpollEvent{
		Events: syscall.EPOLLRDHUP | syscall.EPOLLHUP | syscall.EPOLLERR | syscall.EPOLLONESHOT,
		Fd:     id,
	}
	var ctlErr error
	if err := raw.Control(func(fd uintptr) {
		ctlErr = syscall.EpollCtl(w.epfd, syscall.EPOLL_CTL_ADD, int(fd), ev)
	}); err != nil || ctlErr != nil {
		w.mu.Lock()
		delete(w.conns, id)
		w.mu.Unlock()
		return
	}

	w.mu.Lock()
	if w.stopped {
		delete(w.conns, id)
		w.mu.Unlock()
		return
	}
	c.watcher = w
	c.watcherID = id
	w.mu.Unlock()
}

func (w *connWatcher) remove(c *conn) {
	if w == nil || c.watcher != w {
		return
	}
	id := c.watcherID
	c.watcher = nil
	c.watcherID = 0

	w.mu.Lock()
	delete(w.conns, id)
	stopped := w.stopped
	w.mu.Unlock()
	if stopped {
		return
	}
	if sc, ok := c.conn.(syscall.Conn); ok {
		if raw, err := sc.SyscallConn(); err == nil {
			_ = raw.Control(func(fd uintptr) {
				_ = syscall.EpollCtl(w.epfd, syscall.EPOLL_CTL_DEL, int(fd), nil)
			})
		}
	}
}

func (w *connWatcher) run() {
	defer w.wg.Done()
	defer close(w.done)

	events := make([]syscall.EpollEvent, 64)
	for {
		n, err := syscall.EpollWait(w.epfd, events, -1)
		if err != nil {
			if err == syscall.EINTR {
				continue
			}
			return
		}
		for i := 0; i < n; i++ {
			if events[i].Fd == watcherWakeID {
				return
			}
			w.mu.Lock()
			c := w.conns[events[i].Fd]
			w.mu.Unlock()
			if c != nil && c.cancel != nil {
				c.cancel()
			}
		}
	}
}

func (w *connWatcher) close() {
	if w == nil {
		return
	}
	w.mu.Lock()
	if w.stopped {
		w.mu.Unlock()
		return
	}
	w.stopped = true
	w.mu.Unlock()

	_, _ = syscall.Write(w.wakeW, []byte{1})
	<-w.done
	_ = syscall.Close(w.epfd)
	_ = syscall.Close(w.wakeR)
	_ = syscall.Close(w.wakeW)
}
