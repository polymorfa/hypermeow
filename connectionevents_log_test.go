package whatsmeow

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/types/events"
	waLog "github.com/polymorfa/hypermeow/util/log"
)

type recordingLog struct {
	mu    sync.Mutex
	lines []string
}

func (l *recordingLog) add(msg string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines = append(l.lines, fmt.Sprintf(msg, args...))
}

func (l *recordingLog) Warnf(msg string, args ...any)  { l.add(msg, args...) }
func (l *recordingLog) Errorf(msg string, args ...any) { l.add(msg, args...) }
func (l *recordingLog) Infof(msg string, args ...any)  { l.add(msg, args...) }
func (l *recordingLog) Debugf(msg string, args ...any) { l.add(msg, args...) }
func (l *recordingLog) Sub(string) waLog.Logger        { return l }

func (l *recordingLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return strings.Join(l.lines, "\n")
}

func TestConnectFailureLogsOmitNodeAttributes(t *testing.T) {
	const private = "SYNTHETIC-private-value"
	for _, test := range []struct {
		reason string
		want   string
	}{
		{events.ConnectFailureTempBanned.NumberString(), "Temporary ban connect failure: "},
		{"499", "Unknown connect failure: 499"},
	} {
		t.Run(test.reason, func(t *testing.T) {
			cli, _, _ := newTestRemote(t)
			log := &recordingLog{}
			cli.Log = log
			got := make(chan any, 1)
			cli.AddEventHandler(func(evt any) {
				switch evt.(type) {
				case *events.TemporaryBan, *events.ConnectFailure:
					got <- evt
				}
			})
			cli.handleConnectFailure(context.Background(), &waBinary.Node{Tag: "failure", Attrs: waBinary.Attrs{
				"reason":  test.reason,
				"code":    "101",
				"expire":  "3600",
				"message": private,
				"url":     "https://example.com/?value=" + private,
			}})
			evt := <-got
			if failure, ok := evt.(*events.ConnectFailure); ok && (failure.Message != private || failure.Raw == nil) {
				t.Error("the event lost its message or raw node")
			}
			if ban, ok := evt.(*events.TemporaryBan); ok && (ban.Code != 101 || ban.Expire.Hours() != 1) {
				t.Errorf("unexpected ban event: %+v", ban)
			}
			lines := log.String()
			if !strings.Contains(lines, test.want) {
				t.Errorf("missing %q in log:\n%s", test.want, lines)
			}
			if strings.Contains(lines, private) {
				t.Errorf("log contains a node attribute:\n%s", lines)
			}
		})
	}
}
