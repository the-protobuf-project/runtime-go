package apierr

// channel.go holds the failures of a channel (protocol 6.5). Like those of an
// open socket they name no HTTP status of their own: they are reported in a
// status frame, and the runtime resolves the status the same failure would have
// had as an HTTP response.

// MalformedChannelFrame reports an `open` that is not an object of 6.5.2, or a
// `credit` outside 1 to 2147483647.
func MalformedChannelFrame(domain, method string) *Error {
	return socketFailure(InvalidArgument,
		"The frame does not follow the rules of a channel frame.",
		"MALFORMED_FRAME", domain, method)
}

// MetadataNotAllowed reports an `open` whose metadata sets a header that
// describes the connection and not the call.
func MetadataNotAllowed(name, domain, method string) *Error {
	return socketFailure(InvalidArgument,
		"The metadata \""+name+"\" describes the connection and cannot be set on a channel.",
		"METADATA_NOT_ALLOWED", domain, method)
}

// CreditExceeded reports a message sent without credit.
func CreditExceeded(domain, method string) *Error {
	return socketFailure(InvalidArgument, "A message was sent without credit.",
		"CREDIT_EXCEEDED", domain, method)
}

// BufferFull reports a message that would take the messages received and not
// yet taken over the limit of the connection.
func BufferFull(domain, method string) *Error {
	return socketFailure(ResourceExhausted, "The messages waiting to be taken passed the limit of the connection.",
		"BUFFER_FULL", domain, method)
}

// TooManyChannels reports an `open` beyond the channels a connection may have.
func TooManyChannels(domain string) *Error {
	return socketFailure(ResourceExhausted, "This connection has too many open channels.",
		"TOO_MANY_CHANNELS", domain, "")
}

// ChannelCancelled reports a call the client gave up with `cancel`.
func ChannelCancelled(domain, method string) *Error {
	return socketFailure(Cancelled, "The client cancelled the call.", "CANCELLED", domain, method)
}
