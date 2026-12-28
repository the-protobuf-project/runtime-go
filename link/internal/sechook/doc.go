// Package sechook is the test-only hook of the vector step send_counter
// (vectors.md, "Protected sessions"): it sets the counter of the next SEALED
// packet that a keyed core builds. Link's own code never calls it.
//
// The package is under internal, so only code of this module can import it: a
// product, which is another module, cannot set a counter. The core registers its
// implementation here when it is set up. The only users are the tests of the
// core and of the root package that replay the vectors of protected sessions.
package sechook
