// The broker of the tests is its own module, so that the mochi-mqtt broker and
// its many dependencies stay out of the link module: a test builds it with go
// build, from this folder, and runs it as a process.
module example.test/linkmqttbroker

go 1.26.4

require github.com/mochi-mqtt/server/v2 v2.7.9

require (
	github.com/gorilla/websocket v1.5.3 // indirect
	github.com/rs/xid v1.6.0 // indirect
	gopkg.in/yaml.v3 v3.0.1 // indirect
)
