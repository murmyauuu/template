package server

import (
	"context"
	"errors"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	domaintrip "github.com/murmyauuu/template/internal/domain/trip"
	tripv1 "github.com/murmyauuu/template/internal/generated/trip/v1"
)

func rpcError(ctx context.Context, method string, err error) error {
	if err == nil {
		return nil
	}
	var validation domaintrip.ValidationError
	switch {
	case errors.As(err, &validation):
		return status.Error(codes.InvalidArgument, validation.Error())
	case errors.Is(err, domaintrip.ErrTripNotFound):
		return status.Error(codes.NotFound, domaintrip.ErrTripNotFound.Error())
	case errors.Is(err, domaintrip.ErrTripCompleted):
		return status.Error(codes.FailedPrecondition, domaintrip.ErrTripCompleted.Error())
	case errors.Is(err, domaintrip.ErrDriverBusy):
		return status.Error(codes.AlreadyExists, domaintrip.ErrDriverBusy.Error())
	}
	if ctxErr := ctx.Err(); ctxErr != nil && errors.Is(err, ctxErr) {
		return status.FromContextError(ctxErr).Err()
	}
	// Health, reflection и сгенерированный Watch возвращают коды протокола.
	if method == tripv1.TripService_WatchTripPositions_FullMethodName ||
		!strings.HasPrefix(method, "/"+tripv1.TripService_ServiceDesc.ServiceName+"/") {
		if _, ok := status.FromError(err); ok {
			return err
		}
	}
	return status.Error(codes.Internal, "internal server error")
}
