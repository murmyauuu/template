package create

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"net/http"

	"github.com/google/uuid"

	"github.com/murmyauuu/template/api"
	domaintrip "github.com/murmyauuu/template/internal/domain/trip"
	httpx "github.com/murmyauuu/template/internal/http"
	"github.com/murmyauuu/template/internal/http/domainerror"
	uc "github.com/murmyauuu/template/internal/usecase/trip/position/create"
)

const maxPositionBodySize = 64 * 1024

type usecase interface {
	Execute(ctx context.Context, in uc.Input) (uc.Output, error)
}

type positionCanceller interface {
	Remove(tripID uuid.UUID)
}

type Handler struct {
	Usecase usecase
	Queue   positionCanceller
	Logger  *slog.Logger
}

func (h *Handler) CreateTripPosition(w http.ResponseWriter, r *http.Request, tripID api.TripId) {
	data, err := decodePositionData(r.Context(), w, r)
	if err != nil {
		writeProblem(w, r, domaintrip.ValidationError{Reason: "Request body is invalid"})
		return
	}
	out, err := h.Usecase.Execute(r.Context(), toInput(tripID, data))
	if err != nil {
		writeProblem(w, r, err)
		if h.Logger != nil {
			status, _ := domainerror.Problem(err)
			if status >= http.StatusInternalServerError {
				h.Logger.ErrorContext(r.Context(), "position operation failed", "error", err)
			}
		}
		return
	}
	if h.Queue != nil {
		h.Queue.Remove(tripID)
	}
	httpx.WriteJSON(w, http.StatusCreated, "application/json", toAPI(out.Position))
}

func writeProblem(w http.ResponseWriter, r *http.Request, err error) {
	status, body := domainerror.Problem(err)
	body.Instance = &r.URL.Path
	httpx.WriteProblem(w, status, body)
}

func decodePositionData(ctx context.Context, w http.ResponseWriter, r *http.Request) (api.PositionData, error) {
	if err := ctx.Err(); err != nil {
		return api.PositionData{}, err
	}
	mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" {
		return api.PositionData{}, fmt.Errorf("expected application/json")
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxPositionBodySize)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return api.PositionData{}, fmt.Errorf("read request body: %w", err)
	}
	fields, ok := strictObject(body, "coordinates", "recorded_at")
	if !ok {
		return api.PositionData{}, fmt.Errorf("expected required position fields only")
	}
	if _, ok := strictObject(fields["coordinates"], "latitude", "longitude"); !ok {
		return api.PositionData{}, fmt.Errorf("expected both coordinate fields only")
	}
	var data api.PositionData
	if err := json.Unmarshal(body, &data); err != nil {
		return api.PositionData{}, fmt.Errorf("decode position: %w", err)
	}
	return data, nil
}

func strictObject(raw json.RawMessage, names ...string) (map[string]json.RawMessage, bool) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil || len(fields) != len(names) {
		return nil, false
	}
	for _, name := range names {
		value, exists := fields[name]
		if !exists || bytes.Equal(bytes.TrimSpace(value), []byte("null")) {
			return nil, false
		}
	}
	return fields, true
}
