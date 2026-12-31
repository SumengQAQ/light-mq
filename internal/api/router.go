package api

import (
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"

	"github.com/SumengQAQ/light-mq/internal/app"
	"github.com/SumengQAQ/light-mq/internal/domain/module/entity/event"
	"github.com/SumengQAQ/light-mq/internal/domain/module/entity/event_group"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/event_group_id"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/result"
	"github.com/SumengQAQ/light-mq/internal/domain/module/value/state"
	"github.com/SumengQAQ/light-mq/internal/dto"
	"github.com/SumengQAQ/light-mq/internal/infra"
)

type Router struct {
	submitService      *app.SubmitService
	applyResultService *app.ApplyResultService
}

func NewRouter(
	submitService *app.SubmitService,
	applyResultService *app.ApplyResultService,
) Router {
	return Router{
		submitService:      submitService,
		applyResultService: applyResultService,
	}
}

func WriteError(
	w http.ResponseWriter,
	status int,
	code string,
	message string,
) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)

	if err := json.NewEncoder(w).Encode(dto.ErrorOut{
		Code:    code,
		Message: message,
	}); err != nil {
		slog.Error("write error response failed", "error", err)
	}
}

func WriteJSON(
	w http.ResponseWriter,
	status int,
	data any,
) error {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)

	return json.NewEncoder(w).Encode(data)
}

func (router Router) AddEvent(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	defer r.Body.Close()

	var req dto.AddEventIn
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
			WriteError(
				w,
				http.StatusRequestEntityTooLarge,
				ErrCodePayloadTooLarge,
				"Request body is too large",
			)
			return
		}
		WriteError(
			w,
			http.StatusBadRequest,
			ErrCodeInvalidJSON,
			"Request body is not valid JSON",
		)
		return
	}

	eventID, err := router.submitService.AddEvent(
		r.Context(),
		event_group_id.EventGroupID{
			QueueID:   req.QueueID,
			GroupName: req.GroupName,
		},
		req.Seq,
		req.End,
		req.Payload,
	)
	if err != nil {
		switch {
		case errors.Is(err, event.ErrInvalidSequence),
			errors.Is(err, app.ErrQueueOutOfRange):
			WriteError(w, http.StatusBadRequest, ErrCodeInvalidArgument, err.Error())
		case errors.Is(err, infra.ErrNotFound):
			WriteError(w, http.StatusNotFound, ErrCodeEventGroupNotFound, err.Error())
		case errors.Is(err, infra.ErrConflict),
			errors.Is(err, event_group.ErrDuplicateEndEvent),
			errors.Is(err, event_group.ErrEventSeqExceedsEnd):
			WriteError(w, http.StatusConflict, ErrCodeResourceConflict, err.Error())
		case errors.Is(err, infra.ErrUnavailable):
			WriteError(w, http.StatusServiceUnavailable, ErrCodeInternal, err.Error())
		default:
			WriteError(w, http.StatusInternalServerError, ErrCodeInternal, err.Error())
		}
		return
	}

	if err := WriteJSON(w, http.StatusCreated, dto.AddEventOut{
		EventID: eventID,
	}); err != nil {
		slog.Error("write response failed", "error", err)
	}
}

func (router Router) HandleResult(w http.ResponseWriter, r *http.Request) {
	defer r.Body.Close()

	var req dto.HandleResultIn
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
			WriteError(
				w,
				http.StatusRequestEntityTooLarge,
				ErrCodePayloadTooLarge,
				"Request body is too large",
			)
			return
		}
		WriteError(
			w,
			http.StatusBadRequest,
			ErrCodeInvalidJSON,
			"Request body is not valid JSON",
		)
		return
	}

	newState, err := router.applyResultService.HandleResult(
		r.Context(),
		result.Result{
			EventGroupID: event_group_id.EventGroupID{
				QueueID:   req.QueueID,
				GroupName: req.GroupName,
			},
			Success: req.Success,
		},
	)
	if err != nil {
		switch {
		case errors.Is(err, infra.ErrNotFound):
			WriteError(w, http.StatusNotFound, ErrCodeEventGroupNotFound, err.Error())
		case errors.Is(err, state.ErrInvalidStateTransition):
			WriteError(w, http.StatusConflict, ErrCodeResourceConflict, err.Error())
		default:
			WriteError(w, http.StatusInternalServerError, ErrCodeInternal, err.Error())
		}
		return
	}

	if err := WriteJSON(w, http.StatusCreated, dto.HandleResultOut{
		State: newState,
	}); err != nil {
		slog.Error("write response failed", "error", err)
	}
}
