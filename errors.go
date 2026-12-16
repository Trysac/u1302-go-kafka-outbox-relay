package gokafkaoutboxrelay

// Error is the base error type of the library. Code is a stable
// machine-readable identifier; Err is the wrapped cause, if any. Messages
// never contain payload contents or more than 200 characters of input.
type Error struct {
	Code    string
	Message string
	Err     error
}

// Error returns the message prefixed with the package name.
func (e *Error) Error() string {
	if e.Err != nil {
		return "gokafkaoutboxrelay: " + e.Message + ": " + e.Err.Error()
	}
	return "gokafkaoutboxrelay: " + e.Message
}

// Unwrap returns the wrapped cause.
func (e *Error) Unwrap() error { return e.Err }

// Stable machine-readable error codes used by [Error].
const (
	ErrCodeBlank    = "blank"
	ErrCodeLimit    = "limit_exceeded"
	ErrCodeInvalid  = "invalid"
	ErrCodeCapacity = "invalid_capacity"
	ErrCodeStore    = "store_error"
	ErrCodePublish  = "publish_error"
	ErrCodeFault    = "fault_injected"
	ErrCodeRegistry = "invalid_registry"
	ErrCodeNoClaim  = "no_claim_in_progress"
	ErrCodeEntropy  = "entropy_unavailable"
)
