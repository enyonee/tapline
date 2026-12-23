// Package metrics names the listener's Prometheus metrics; labels carry transports and codes, never tenants'
// secrets, addresses or bodies.
package metrics

import "github.com/prometheus/client_golang/prometheus"

var (
	// Events counts events by what the API did with them.
	Events = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "tapline_events_total", Help: "Events posted to the API by outcome.",
	}, []string{"transport", "outcome"})
	// Failures counts ended connection attempts by error code.
	Failures = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "tapline_connection_errors_total", Help: "Ended connection attempts by error code.",
	}, []string{"transport", "code"})
	// Connections is the number of connections by status.
	Connections = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "tapline_connections", Help: "Held connections by transport and status.",
	}, []string{"transport", "status"})
	// APIErrors counts failed calls to the API.
	APIErrors = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "tapline_api_errors_total", Help: "Failed calls of the listener to the API.",
	}, []string{"call"})
	// Sends counts connection_send outcomes.
	Sends = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "tapline_sends_total", Help: "connection_send outcomes.",
	}, []string{"outcome"})
)

// Register adds the metrics to a registry.
func Register(r prometheus.Registerer) {
	r.MustRegister(Events, Failures, Connections, APIErrors, Sends)
}
