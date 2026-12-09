// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache-2.0 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/)
// Copyright 2026-Present Datadog, Inc.

package session

import (
	"context"
	"fmt"
	"runtime/debug"

	"github.com/jackc/pgx/v5/pgproto3"

	pgproxy "github.com/DataDog/pg-proxy"
	"github.com/DataDog/pg-proxy/pkg/link"
	"github.com/DataDog/pg-proxy/pkg/pool"
)

// CheckoutMeta describes the backend connection acquired for one checkout.
// Passed by value to observers; it never exposes the link or raw connection.
type CheckoutMeta struct {
	ClusterName string
	// Pool identifies the pool the connection came from, after any replica
	// fallback. Use it to tell pools apart. Don't Acquire, Close or Reset it from
	// a callback, which runs on the session goroutine.
	Pool pool.Pool
	// EffectiveRole is the passthrough role when a RoleSession sets it, otherwise
	// the user the connection logged in as. It doesn't reflect a role a client set
	// with SET ROLE or SET SESSION AUTHORIZATION, on this checkout or an earlier
	// one that left it in place.
	EffectiveRole string
	Rerouted      bool
	ForReadQuery  bool
	// Annotation holds the optional value returned by a backend CheckoutAnnotator.
	Annotation any
}

// AcquiredLink pairs a checked-out link with its checkout metadata.
type AcquiredLink struct {
	Link link.Link
	Meta CheckoutMeta
}

// CheckoutBackend is implemented by backends that return CheckoutMeta alongside
// each checked-out link. A Backend that doesn't implement it, such as an
// embedder's wrapper around backend.Runtime, checks out through Acquire, and
// observers then get an empty CheckoutMeta.
type CheckoutBackend interface {
	Backend
	Checkout(context.Context, LinkRequest) (AcquiredLink, error)
}

// Observer receives read-only session lifecycle and protocol notifications.
//
// Every callback runs synchronously on the session goroutine with no session
// locks held. Implementations must return promptly, must not mutate message
// values, and must copy any message data retained after returning.
//
// If a callback panics, the session recovers, disables only that observer,
// calls its OnClosed once (if not already closed), and continues serving the
// session and any remaining observers.
//
// Embed NoopObserver to implement only the callbacks needed.
type Observer interface {
	OnCheckout(CheckoutMeta)
	OnRelease()
	OnFrontendMessage(pgproto3.FrontendMessage)
	OnBackendMessage(pgproto3.BackendMessage)
	OnClientFlushSucceeded()
	OnClosed()
}

// PanicNotifier is optionally implemented by an Observer that needs to emit its
// own telemetry when the session recovers a panic from one of its callbacks.
// hook names the callback: "checkout", "release", "frontend_message",
// "backend_message", "client_flush_succeeded" or "closed".
type PanicNotifier interface {
	OnPanic(hook string, recovered any)
}

// NoopObserver is an embeddable Observer whose methods do nothing.
type NoopObserver struct{}

func (NoopObserver) OnCheckout(CheckoutMeta)                    {}
func (NoopObserver) OnRelease()                                 {}
func (NoopObserver) OnFrontendMessage(pgproto3.FrontendMessage) {}
func (NoopObserver) OnBackendMessage(pgproto3.BackendMessage)   {}
func (NoopObserver) OnClientFlushSucceeded()                    {}
func (NoopObserver) OnClosed()                                  {}

// initObservers drops nil entries, so an empty result means no observers. An
// observer's entry is set to nil once it is disabled.
func initObservers(observers []Observer) []Observer {
	var active []Observer
	for _, obs := range observers {
		if obs != nil {
			active = append(active, obs)
		}
	}
	return active
}

// reportObserverPanic counts and logs a panic recovered from obs, then passes it
// to obs.OnPanic if obs is a PanicNotifier.
func (s *Session) reportObserverPanic(obs Observer, hook string, recovered any) {
	s.recordObserverPanic(hook)
	pgproxy.Logger().Error("session observer panicked and was disabled",
		"hook", hook, "observer", fmt.Sprintf("%T", obs), "panic", recovered,
		"stack", string(debug.Stack()), "session_id", s.pid)
	if notifier, ok := obs.(PanicNotifier); ok {
		s.callObserverPanicNotifier(notifier, hook, recovered)
	}
}

func (s *Session) callObserverPanicNotifier(notifier PanicNotifier, hook string, recovered any) {
	defer func() {
		if r := recover(); r != nil {
			pgproxy.Logger().Error("session observer OnPanic panicked",
				"hook", hook, "observer", fmt.Sprintf("%T", notifier), "panic", r,
				"stack", string(debug.Stack()), "session_id", s.pid)
		}
	}()
	notifier.OnPanic(hook, recovered)
}

func (s *Session) notifyCheckout(meta CheckoutMeta) {
	s.notifyObservers("checkout", func(o Observer) { o.OnCheckout(meta) })
}

func (s *Session) notifyRelease() {
	s.notifyObservers("release", Observer.OnRelease)
}

func (s *Session) notifyFrontendMessage(msg pgproto3.FrontendMessage) {
	s.notifyObservers("frontend_message", func(o Observer) { o.OnFrontendMessage(msg) })
}

func (s *Session) notifyBackendMessage(msg pgproto3.BackendMessage) {
	s.notifyObservers("backend_message", func(o Observer) { o.OnBackendMessage(msg) })
}

func (s *Session) notifyClientFlushSucceeded() {
	s.notifyObservers("client_flush_succeeded", Observer.OnClientFlushSucceeded)
}

// notifyObservers runs call for each active observer. A panic disables only
// that observer, and hook names the callback in the panic metric and log.
func (s *Session) notifyObservers(hook string, call func(Observer)) {
	for i, obs := range s.observers {
		if obs != nil {
			s.callObserver(i, obs, hook, call)
		}
	}
}

func (s *Session) callObserver(i int, obs Observer, hook string, call func(Observer)) {
	defer func() {
		if r := recover(); r != nil {
			s.observers[i] = nil
			s.reportObserverPanic(obs, hook, r)
			s.callObserverClosed(obs)
		}
	}()
	call(obs)
}

func (s *Session) notifyClosed() {
	for i, obs := range s.observers {
		if obs != nil {
			s.observers[i] = nil
			s.callObserverClosed(obs)
		}
	}
}

// callObserverClosed calls OnClosed on an observer that is already disabled.
func (s *Session) callObserverClosed(obs Observer) {
	defer func() {
		if r := recover(); r != nil {
			s.reportObserverPanic(obs, "closed", r)
		}
	}()
	obs.OnClosed()
}
