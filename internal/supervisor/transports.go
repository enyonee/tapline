package supervisor

import (
	"context"

	"github.com/enyonee/tapline/internal/conn"
	"github.com/enyonee/tapline/internal/desc"
	"github.com/enyonee/tapline/internal/transport/imap"
	"github.com/enyonee/tapline/internal/transport/mqtt"
	"github.com/enyonee/tapline/internal/transport/poll"
	"github.com/enyonee/tapline/internal/transport/sse"
	"github.com/enyonee/tapline/internal/transport/websocket"
)

// Transport holds one connection until ctx ends or a failure ends it.
type Transport func(ctx context.Context, env *conn.Env) error

// Transports maps the transport names to their runners.
var Transports = map[string]Transport{
	desc.Websocket: websocket.Run,
	desc.HTTPPollT: poll.Run,
	desc.SSET:      sse.Run,
	desc.IMAPT:     imap.Run,
	desc.MQTTT:     mqtt.Run,
}
