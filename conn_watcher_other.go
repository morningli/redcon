//go:build !linux

package redcon

// connWatcher is a no-op on platforms without epoll. Disconnects are still
// observed through read/write errors in the connection loop.
type connWatcher struct{}

func newConnWatcher() *connWatcher { return nil }

func (w *connWatcher) add(c *conn)    {}
func (w *connWatcher) remove(c *conn) {}
func (w *connWatcher) close()         {}
