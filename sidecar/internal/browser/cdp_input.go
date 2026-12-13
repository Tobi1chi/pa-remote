package browser

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/gorilla/websocket"
)

type cdpTarget struct {
	ID                   string `json:"id"`
	Type                 string `json:"type"`
	Title                string `json:"title"`
	WebSocketDebuggerURL string `json:"webSocketDebuggerUrl"`
}

// CDPInputSink dispatches strictly lease-authorized mobile/web input events to pa-browser via Chrome DevTools Protocol.
type CDPInputSink struct {
	cdpPort int
	http    *http.Client
	dialer  *websocket.Dialer
}

func NewCDPInputSink(cdpPort int) *CDPInputSink {
	if cdpPort <= 0 {
		cdpPort = 47831
	}
	return &CDPInputSink{
		cdpPort: cdpPort,
		http:    &http.Client{Timeout: 3 * time.Second},
		dialer:  &websocket.Dialer{HandshakeTimeout: 3 * time.Second},
	}
}

func (c *CDPInputSink) pickTarget(ctx context.Context, windowID string) (string, error) {
	url := fmt.Sprintf("http://127.0.0.1:%d/json/list", c.cdpPort)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return "", err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()

	var targets []cdpTarget
	if err := json.NewDecoder(resp.Body).Decode(&targets); err != nil {
		return "", err
	}
	var fallback string
	for _, t := range targets {
		if t.WebSocketDebuggerURL == "" {
			continue
		}
		if windowID != "" && (t.ID == windowID || strings.Contains(t.WebSocketDebuggerURL, windowID)) {
			return t.WebSocketDebuggerURL, nil
		}
		if fallback == "" && t.Type == "page" {
			fallback = t.WebSocketDebuggerURL
		}
	}
	if fallback != "" {
		return fallback, nil
	}
	return "", errors.New("no active CDP page target found")
}

// Dispatch sends a single authorized InputEvent over CDP to the target browser window.
func (c *CDPInputSink) Dispatch(lease Lease, evt InputEvent) error {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()

	wsURL, err := c.pickTarget(ctx, lease.WindowID)
	if err != nil {
		return err
	}
	conn, _, err := c.dialer.DialContext(ctx, wsURL, nil)
	if err != nil {
		return err
	}
	defer conn.Close()

	sendCmd := func(id int, method string, params map[string]any) error {
		return conn.WriteJSON(map[string]any{
			"id":     id,
			"method": method,
			"params": params,
		})
	}

	switch evt.Kind {
	case "tap":
		if err := sendCmd(1, "Input.dispatchMouseEvent", map[string]any{
			"type": "mousePressed", "x": evt.X, "y": evt.Y, "button": "left", "clickCount": 1,
		}); err != nil {
			return err
		}
		return sendCmd(2, "Input.dispatchMouseEvent", map[string]any{
			"type": "mouseReleased", "x": evt.X, "y": evt.Y, "button": "left", "clickCount": 1,
		})
	case "move":
		return sendCmd(1, "Input.dispatchMouseEvent", map[string]any{
			"type": "mouseMoved", "x": evt.X, "y": evt.Y,
		})
	case "scroll":
		return sendCmd(1, "Input.dispatchMouseEvent", map[string]any{
			"type": "mouseWheel", "x": evt.X, "y": evt.Y, "deltaX": evt.DeltaX, "deltaY": evt.DeltaY,
		})
	case "key":
		if evt.Key == "" {
			return nil
		}
		if err := sendCmd(1, "Input.dispatchKeyEvent", map[string]any{
			"type": "keyDown", "key": evt.Key,
		}); err != nil {
			return err
		}
		return sendCmd(2, "Input.dispatchKeyEvent", map[string]any{
			"type": "keyUp", "key": evt.Key,
		})
	case "text", "otp":
		if evt.Text == "" {
			return nil
		}
		return sendCmd(1, "Input.insertText", map[string]any{
			"text": evt.Text,
		})
	default:
		return fmt.Errorf("unsupported input kind: %s", evt.Kind)
	}
}
