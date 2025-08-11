package message
import(
	"time"
)
type LogEntry struct {
	File       string    `json:"file"`
	Host       string    `json:"host"`
	Message    string    `json:"message"`
	SourceType string    `json:"source_type"`
	Timestamp  time.Time `json:"timestamp"`
}