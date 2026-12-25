package route

// status.go is the status mapping a generated table carries (protocol 5.2, 5.5,
// 6.4.8). The runtime reads these numbers and never http.yaml.

// Codes is the number of gRPC status codes: OK (0) and the 16 error codes.
const Codes = 17

// CodeTable maps the gRPC codes 0..16 to a number for one set of methods: to
// HTTP statuses (protocol 5.2), where entry 0 is the default success status, or to
// WebSocket close codes (protocol 6.4.8), where entry 0 is 1000.
type CodeTable [Codes]uint16

// WithStatus sets the HTTP status tables Method.Status indexes into and whether
// the gRPC status headers are on (protocol 5.2), and returns the table.
//
// Zero-value rule: a table without status tables means the defaults of protocol
// 5.2, and the status headers are on.
func (t *Table) WithStatus(tables []CodeTable, headers bool) *Table {
	t.statuses = tables
	t.noStatusHeaders = !headers
	return t
}

// WithCloseCodes sets the WebSocket close-code tables, which Method.Status
// indexes into as it does the status tables, and returns the table. Without them
// the defaults of protocol 6.4.8 apply.
func (t *Table) WithCloseCodes(tables []CodeTable) *Table {
	t.closeCodes = tables
	return t
}

// Statuses returns the status tables, entry 0 first; empty means the defaults.
func (t *Table) Statuses() []CodeTable { return t.statuses }

// CloseCodes returns the close-code tables, entry 0 first; empty means the
// defaults.
func (t *Table) CloseCodes() []CodeTable { return t.closeCodes }

// StatusHeaders reports whether the gRPC status headers are on (protocol 5.2).
func (t *Table) StatusHeaders() bool { return !t.noStatusHeaders }
