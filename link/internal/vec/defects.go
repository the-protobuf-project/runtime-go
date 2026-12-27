package vec

// defect is a case of the shared files that does not follow vectors.md, and what
// the runner adds so that the case runs. The files are read-only here; the list
// is a request to fix them in the link repository, after which an entry does
// nothing (an unused nonce stays in the queue). The list is empty now.
type defect struct {
	nonces []uint32 // extra values for the nonce queue, before the first step
	note   string
}

// defects is keyed by "file/case". It is empty: the shared files are correct.
var defects = map[string]defect{}
