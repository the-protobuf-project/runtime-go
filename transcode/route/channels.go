package route

// channels.go is the one setting of the table that is a path of its own: the
// WebSocket channel endpoint of protocol 6.5.1.

// WithChannels sets the path of the channel endpoint and returns the table. The
// generator has already checked that no binding matches the path, so the
// runtime compares it exactly and never routes it. An empty path turns the
// endpoint off, which is the default.
func (t *Table) WithChannels(path string) *Table {
	t.channels = path
	return t
}

// Channels returns the path of the channel endpoint, or "" when it is off.
func (t *Table) Channels() string { return t.channels }
