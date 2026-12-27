// Package host is the host of the starter: it runs eight phases against any
// device that serves the Thermometer service of examples/starter, and says what it
// sees in lines that begin with "host: ", the same lines as the C host of runtime-cpp
// and, for the phases they share, the Kotlin host of runtime-kotlin.
//
// The phases are: the session and the names, three readings of the topic,
// ConfigureReporting (an interval and the readings that follow it), the edges of
// ConfigureReporting (too short, too long), ReplayReadings with a consumer that is
// slower than the device, a count that the device refuses, a replay that the host
// cancels, and a replay that runs into its deadline. After the last two a replay
// must still work: the device freed its state.
package host
