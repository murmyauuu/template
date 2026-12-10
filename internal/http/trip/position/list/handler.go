package list

import (
	"context"
	"log/slog"
	"net/http"

	"github.com/murmyauuu/template/api"
	httpx "github.com/murmyauuu/template/internal/http"
	"github.com/murmyauuu/template/internal/http/domainerror"
	uc "github.com/murmyauuu/template/internal/usecase/trip/position/list"
)

type usecase interface {
	Execute(ctx context.Context, input uc.Input) (uc.Output, error)
}

type Handler struct {
	Usecase usecase
	Logger  *slog.Logger
}

func (h *Handler) ListTripPositions(w http.ResponseWriter, r *http.Request, tripID api.TripId) {
	out, err := h.Usecase.Execute(r.Context(), uc.Input{TripId: tripID})
	if err != nil {
		status, body := domainerror.Problem(err)
		body.Instance = &r.URL.Path
		httpx.WriteProblem(w, status, body)
		if status >= http.StatusInternalServerError && h.Logger != nil {
			h.Logger.ErrorContext(r.Context(), "position operation failed", "error", err)
		}
		return
	}
	httpx.WriteJSON(w, http.StatusOK, "application/json", api.TripPositionsResponse{Positions: toAPI(out.Positions)})
}
