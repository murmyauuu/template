package push

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"

	positions "github.com/murmyauuu/template/internal/worker/positions"
)

type request struct {
	RequestID   string            `json:"request_id"`
	RecipientID uuid.UUID         `json:"recipient_id"`
	Kind        string            `json:"kind"`
	Data        map[string]string `json:"data"`
}

// Gateway ходит в Push Service по HTTP. У клиента свой транспорт и таймаут,
// ретраев и rate limiter здесь нет — это относится к работе 5.
type Gateway struct {
	client *http.Client
	url    string
}

func New(endpoint string, timeout time.Duration) *Gateway {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	return &Gateway{
		client: &http.Client{Transport: otelhttp.NewTransport(transport), Timeout: timeout},
		url:    endpoint,
	}
}

func (g *Gateway) RequestPosition(ctx context.Context, driverID, tripID uuid.UUID) error {
	payload, err := json.Marshal(request{
		RequestID:   uuid.NewString(),
		RecipientID: driverID,
		Kind:        "REQUEST_POSITION",
		Data:        map[string]string{"trip_id": tripID.String()},
	})
	if err != nil {
		return fmt.Errorf("%w: encode request: %v", positions.ErrPushTransport, err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, g.url, bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("%w: build request: %v", positions.ErrPushTransport, err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := g.client.Do(req)
	if err != nil {
		return fmt.Errorf("%w: %v", positions.ErrPushTransport, err)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)

	switch {
	case resp.StatusCode == http.StatusAccepted:
		return nil
	case resp.StatusCode >= 400 && resp.StatusCode < 500:
		return fmt.Errorf("%w: status %d", positions.ErrPushClient, resp.StatusCode)
	default:
		return fmt.Errorf("%w: status %d", positions.ErrPushServer, resp.StatusCode)
	}
}

// Close закрывает простаивающие соединения. Вызывается при остановке сервиса.
func (g *Gateway) Close() {
	g.client.CloseIdleConnections()
}
