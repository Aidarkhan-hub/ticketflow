package booking

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"time"

	"ticketflow/internal/events"
	"ticketflow/internal/platform"
)

type API struct {
	Svc      *Service
	IsLeader func() bool
}

func (a *API) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		platform.WriteJSON(w, 200, map[string]any{"status": "ok", "instance": platform.Hostname()})
	})
	mux.HandleFunc("GET /events", a.listEvents)
	mux.HandleFunc("POST /events", a.createEvent)
	mux.HandleFunc("GET /events/{id}/seats", a.seatMap)
	mux.HandleFunc("POST /bookings", a.createBooking)
	mux.HandleFunc("GET /bookings/{id}", a.getBooking)
	mux.HandleFunc("GET /users/{userID}/bookings", a.userBookings)
	mux.HandleFunc("GET /admin/replication", a.replication)
	mux.HandleFunc("GET /admin/leader", a.leader)
	mux.HandleFunc("GET /admin/encoding-demo", a.encodingDemo)
	return platform.Middleware(a.Svc.Log, mux)
}

func (a *API) fail(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ErrValidation):
		platform.WriteError(w, http.StatusBadRequest, err.Error())
	case errors.Is(err, ErrNotFound):
		platform.WriteError(w, http.StatusNotFound, err.Error())
	case errors.Is(err, ErrSeatsUnavailable):
		platform.WriteError(w, http.StatusConflict, err.Error())
	default:
		a.Svc.Log.Error("request failed", "err", err)
		platform.WriteError(w, http.StatusInternalServerError, "internal error")
	}
}

// ?consistency=strong — читать с primary, иначе с реплики.
func strong(r *http.Request) bool { return r.URL.Query().Get("consistency") == "strong" }

func (a *API) listEvents(w http.ResponseWriter, r *http.Request) {
	list, src, err := a.Svc.ListEvents(r.Context(), strong(r))
	w.Header().Set("X-Read-From", src)
	if err != nil {
		a.fail(w, err)
		return
	}
	platform.WriteJSON(w, 200, list)
}

func (a *API) createEvent(w http.ResponseWriter, r *http.Request) {
	var req CreateEventRequest
	if err := platform.ReadJSON(r, &req); err != nil {
		platform.WriteError(w, 400, "bad json: "+err.Error())
		return
	}
	id, err := a.Svc.CreateEvent(r.Context(), req)
	if err != nil {
		a.fail(w, err)
		return
	}
	platform.WriteJSON(w, 201, map[string]any{"id": id})
}

func (a *API) seatMap(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		platform.WriteError(w, 400, "bad event id")
		return
	}
	seats, src, err := a.Svc.SeatMap(r.Context(), id, strong(r))
	w.Header().Set("X-Read-From", src)
	if err != nil {
		a.fail(w, err)
		return
	}
	counts := map[string]int{}
	for _, s := range seats {
		counts[s.Status]++
	}
	platform.WriteJSON(w, 200, map[string]any{"event_id": id, "read_from": src, "summary": counts, "seats": seats})
}

func (a *API) createBooking(w http.ResponseWriter, r *http.Request) {
	var req CreateBookingRequest
	if err := platform.ReadJSON(r, &req); err != nil {
		platform.WriteError(w, 400, "bad json: "+err.Error())
		return
	}
	b, replayed, err := a.Svc.CreateBooking(r.Context(), req, r.Header.Get("Idempotency-Key"))
	if err != nil {
		a.fail(w, err)
		return
	}
	if replayed {
		w.Header().Set("Idempotent-Replayed", "true")
		platform.WriteJSON(w, http.StatusOK, b)
		return
	}
	// 202 Accepted: бронь создана, но итог (оплата) будет асинхронно.
	w.Header().Set("Location", "/bookings/"+b.ID)
	platform.WriteJSON(w, http.StatusAccepted, b)
}

func (a *API) getBooking(w http.ResponseWriter, r *http.Request) {
	b, err := a.Svc.GetBooking(r.Context(), r.PathValue("id"))
	if err != nil {
		a.fail(w, err)
		return
	}
	platform.WriteJSON(w, 200, b)
}

func (a *API) userBookings(w http.ResponseWriter, r *http.Request) {
	list, err := a.Svc.ListUserBookings(r.Context(), r.PathValue("userID"))
	if err != nil {
		a.fail(w, err)
		return
	}
	platform.WriteJSON(w, 200, list)
}

// replication показывает состояние потоковой репликации и лаг.
func (a *API) replication(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	out := map[string]any{}

	type standby struct {
		App       string `json:"application_name"`
		State     string `json:"state"`
		SyncState string `json:"sync_state"`
		SentLSN   string `json:"sent_lsn"`
		ReplayLSN string `json:"replay_lsn"`
		LagBytes  int64  `json:"replay_lag_bytes"`
	}
	rows, err := a.Svc.Primary.Query(ctx, `
		SELECT application_name, state, sync_state, sent_lsn::text, coalesce(replay_lsn::text, ''),
		       coalesce(pg_wal_lsn_diff(sent_lsn, replay_lsn), 0)::bigint
		  FROM pg_stat_replication`)
	if err == nil {
		var list []standby
		for rows.Next() {
			var s standby
			if err := rows.Scan(&s.App, &s.State, &s.SyncState, &s.SentLSN, &s.ReplayLSN, &s.LagBytes); err == nil {
				list = append(list, s)
			}
		}
		rows.Close()
		out["primary_standbys"] = list
	} else {
		out["primary_error"] = err.Error()
	}

	if a.Svc.Replica != nil {
		var inRecovery bool
		var lagSec *float64
		err := a.Svc.Replica.QueryRow(ctx, `
			SELECT pg_is_in_recovery(),
			       EXTRACT(EPOCH FROM now() - pg_last_xact_replay_timestamp())::float8`).Scan(&inRecovery, &lagSec)
		if err != nil {
			out["replica_error"] = err.Error()
		} else {
			out["replica_in_recovery"] = inRecovery
			out["replica_seconds_since_last_replay"] = lagSec
		}
	}
	platform.WriteJSON(w, 200, out)
}

func (a *API) leader(w http.ResponseWriter, r *http.Request) {
	platform.WriteJSON(w, 200, map[string]any{"instance": platform.Hostname(), "is_leader": a.IsLeader()})
}

// encodingDemo сравнивает одно и то же событие в JSON и Avro (v1 и v2).
func (a *API) encodingDemo(w http.ResponseWriter, r *http.Request) {
	ch := "mobile"
	ev := events.BookingCreated{
		MessageID: platform.NewUUID(), OccurredAt: time.Now().UnixMilli(),
		BookingID: platform.NewUUID(), EventID: 1, UserID: "alice",
		SeatNos: []string{"A-1", "A-2"}, AmountCents: 3000000, Currency: "KZT", Channel: &ch,
	}
	js, _ := json.Marshal(ev)
	v1, err1 := events.EncodeWithSchema(1, ev) // старая схема: поле channel просто не пишется
	v2, err2 := events.EncodeWithSchema(6, ev)
	if err := errors.Join(err1, err2); err != nil {
		a.fail(w, err)
		return
	}
	_, _, decodedV1, _ := events.Decode(v1)
	platform.WriteJSON(w, 200, map[string]any{
		"json_bytes":      len(js),
		"avro_v1_bytes":   len(v1),
		"avro_v2_bytes":   len(v2),
		"avro_v2_hex":     hex.EncodeToString(v2),
		"wire_format":     "[0x00 magic][4B schema id][avro body]",
		"decoded_from_v1": decodedV1, // channel = null: v1-писатель о нём не знал
		"json":            json.RawMessage(js),
	})
}
