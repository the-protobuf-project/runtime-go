package vec

import "errors"

// ErrNotImplemented marks a function of the skeleton that has no body yet.
var ErrNotImplemented = errors.New("link/vec: not implemented")

// Case is one case of a vector file: its name, its link lines and its steps.
type Case struct {
	File, Name string
	// fields: work package C (vectors and peer)
}

// ParseFile reads one .linkvec file and returns its cases in order.
func ParseFile(path string) ([]Case, error) { return nil, ErrNotImplemented }

// Run builds a core for the case and runs its steps; the error names the step
// and the line of the first check that failed.
func Run(c Case) error { return ErrNotImplemented }

// Summary counts the cases of a run, per file.
type Summary struct {
	File          string
	Cases, Failed int
}

// RunDir runs every .linkvec file of dir (16 files, 1665 cases) and returns one
// summary for each file and the first failure of each failed case.
func RunDir(dir string) ([]Summary, error) { return nil, ErrNotImplemented }
