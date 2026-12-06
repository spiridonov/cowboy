package loadgen

// The words and phrases the log lines are made of. They are the vocabulary of ordinary service logs (HTTP, RPC, databases, queues,
// Kubernetes), written for this generator: a few hundred phrases with random parts (ids, numbers, times, paths) make lines that compress
// the way real logs do, not the way a few templates would.

var words = []string{
	"account", "action", "address", "agent", "alert", "analytics", "archive", "asset", "audit", "auth", "backup", "balance", "batch", "billing",
	"blob", "booking", "bucket", "buffer", "cache", "campaign", "cart", "catalog", "channel", "charge", "checkout", "client", "cluster",
	"collector", "comment", "config", "connection", "consumer", "content", "context", "coupon", "credential", "customer", "dashboard", "dataset",
	"delivery", "deployment", "device", "directory", "discount", "document", "domain", "driver", "email", "endpoint", "entitlement", "event",
	"exporter", "feature", "feed", "file", "filter", "flag", "folder", "forecast", "gateway", "group", "handler", "health", "history", "hook",
	"image", "import", "index", "inventory", "invoice", "issue", "job", "journal", "key", "label", "lease", "ledger", "license", "limit",
	"listing", "location", "lock", "log", "mailbox", "manifest", "member", "message", "metric", "migration", "model", "monitor", "namespace",
	"node", "notification", "offer", "order", "organization", "package", "page", "partition", "password", "payment", "permission", "pipeline",
	"plan", "playlist", "policy", "pool", "post", "preference", "price", "product", "profile", "project", "promotion", "provider", "quota",
	"queue", "quote", "rate", "receipt", "record", "refund", "region", "registry", "release", "replica", "report", "request", "reservation",
	"resource", "response", "result", "review", "role", "route", "rule", "sample", "schedule", "schema", "scope", "search", "secret", "segment",
	"service", "session", "settings", "shard", "shipment", "snapshot", "stream", "subscription", "summary", "survey", "table", "tag", "task",
	"team", "template", "tenant", "thread", "ticket", "token", "topic", "trace", "transaction", "transfer", "trigger", "upload", "user",
	"vault", "vendor", "version", "video", "volume", "wallet", "webhook", "widget", "worker", "workflow", "workspace", "zone",
}

var errPhrases = []string{
	"context deadline exceeded", "connection refused", "connection reset by peer", "i/o timeout", "EOF", "unexpected EOF",
	"no such host", "broken pipe", "TLS handshake timeout", "too many open files", "permission denied", "no route to host",
	"read tcp: use of closed network connection", "http2: server sent GOAWAY and closed the connection", "rpc error: code = Unavailable desc = transport is closing",
	"rpc error: code = DeadlineExceeded desc = context deadline exceeded", "rpc error: code = NotFound desc = entity not found",
	"rpc error: code = ResourceExhausted desc = grpc: received message larger than max", "upstream request timeout", "circuit breaker is open",
	"rate limit exceeded", "lock wait timeout exceeded; try restarting transaction", "deadlock detected", "duplicate key value violates unique constraint",
	"pq: could not serialize access due to concurrent update", "redis: connection pool timeout", "kafka: broker not available",
	"S3: SlowDown: Please reduce your request rate", "invalid character '<' looking for beginning of value", "json: cannot unmarshal string into Go value of type int",
	"failed to acquire semaphore: context canceled", "leader election lost", "checksum mismatch", "no healthy upstream", "certificate has expired",
	"unauthorized: token signature is invalid", "forbidden: user lacks permission", "payload too large", "request canceled by client", "out of memory",
	"disk quota exceeded", "unknown revision", "stale read: index is behind", "write conflict, retrying",
}

var userAgents = []string{
	"Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
	"Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.4 Safari/605.1.15",
	"Mozilla/5.0 (X11; Linux x86_64; rv:125.0) Gecko/20100101 Firefox/125.0",
	"Mozilla/5.0 (iPhone; CPU iPhone OS 17_4 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.4 Mobile/15E148 Safari/604.1",
	"Mozilla/5.0 (Linux; Android 14; Pixel 8) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Mobile Safari/537.36",
	"Go-http-client/2.0", "Go-http-client/1.1", "kube-probe/1.29", "curl/8.4.0", "python-requests/2.31.0", "okhttp/4.12.0",
	"Prometheus/2.51.0", "grpc-go/1.63.0", "Apache-HttpClient/5.2.1 (Java/17.0.10)", "axios/1.6.8", "node-fetch/1.0 (+https://github.com/bitinn/node-fetch)",
	"ELB-HealthChecker/2.0", "Amazon CloudFront", "Googlebot/2.1 (+http://www.google.com/bot.html)", "Datadog Agent/7.52.0", "Alloy/v1.0.0",
}

var referers = []string{
	"-", "-", "-", "https://www.google.com/", "https://app.example.com/dashboard", "https://app.example.com/login", "https://example.com/",
	"https://www.bing.com/", "https://duckduckgo.com/", "https://app.example.com/settings/billing", "https://status.example.com/",
}

var pathTemplates = []string{
	"/healthz", "/readyz", "/metrics", "/api/v1/{w}s", "/api/v1/{w}s/{n}", "/api/v1/{w}s/{n}/{w}s", "/api/v2/{w}s/{uuid}", "/api/v2/{w}s/{uuid}/{w}s",
	"/v1/{w}/{h8}", "/graphql", "/static/js/main.{h8}.chunk.js", "/static/css/app.{h8}.css", "/assets/{w}-{h8}.png", "/login", "/logout", "/oauth/token",
	"/api/{w}/search?q={w}&page={i}&limit=50", "/api/v1/{w}s?org_id={n}&from={N}&to={N}", "/internal/{w}/reload", "/ws/{w}", "/favicon.ico",
}

var sqlTemplates = []string{
	"SELECT id, {w}, {w}_at FROM {w}s WHERE {w}_id = {n} AND status = '{w}' ORDER BY created_at DESC LIMIT {i}",
	"UPDATE {w}s SET {w} = {n}, updated_at = now() WHERE id = {n}",
	"INSERT INTO {w}_events ({w}_id, kind, payload, created_at) VALUES ({n}, '{w}', '{b64:40}', now())",
	"SELECT count(*) FROM {w}s WHERE {w}_id IN ({n}, {n}, {n}) AND created_at > now() - interval '{i} minutes'",
	"DELETE FROM {w}_sessions WHERE expires_at < now() - interval '{i} days'",
	"SELECT {w}.id, {w}.name, {w}2.total FROM {w}s {w} JOIN {w}_totals {w}2 ON {w}2.{w}_id = {w}.id WHERE {w}.org_id = {n}",
}

// Application messages: the message is what the program says, the family (logfmt, JSON, klog, ...) decides how a line is made of it.
var infoMsgs = []string{
	"request completed method={method} path={path} status={status} duration={dur} bytes={bytes}",
	"handled request method={method} path={path} status={status} duration={dur} user={user}",
	"served {path} in {dur} for {user}",
	"user logged in user={user} ip={ip} method=password",
	"session created session_id={uuid} user={user} ttl=3600s",
	"order placed order_id={n} user={user} items={i} total={n} currency=EUR",
	"payment authorized payment_id={uuid} amount={n} provider={w}",
	"message published topic={w}.{w} partition={i} offset={N} size={bytes}",
	"message consumed topic={w}.{w} partition={i} offset={N} lag={i} duration={dur}",
	"cache hit key={w}:{n} ttl={i}s",
	"cache miss, loading from {w} store key={w}:{n}",
	"cache refreshed key={w}:{n} entries={i} duration={dur}",
	"query executed rows={i} duration={dur} statement=\"{sql}\"",
	"transaction committed tx={h16} statements={i} duration={dur}",
	"job started job={w}-{w} id={uuid} attempt=1",
	"job finished job={w}-{w} id={uuid} duration={dur} processed={n} failed=0",
	"scheduled task executed task={w}_{w} next_run_in={i}m",
	"config reloaded version={h8} sources={i} duration={dur}",
	"connection established peer={ip}:{port} protocol=h2 tls=1.3",
	"connection closed peer={ip}:{port} bytes_in={bytes} bytes_out={bytes} duration={dur}",
	"health check ok component={w} latency={dur}",
	"upstream response upstream={w}-{w} status={status} duration={dur} retries=0",
	"upload accepted file={w}-{h8}.{w} size={bytes} content_type=application/octet-stream",
	"token refreshed client_id={h16} scope=read:{w} expires_in=3600",
	"webhook delivered target=https://hooks.example.com/{w}/{h8} status={status} duration={dur}",
	"batch flushed items={n} bytes={bytes} destination={w} duration={dur}",
	"lease renewed holder={w}-{i} ttl={i}s",
	"snapshot written index={N} size={bytes} duration={dur}",
	"feature flag evaluated flag={w}_{w} user={user} variant={w} reason=rule_match",
	"email queued to={email} template={w}_{w} message_id={uuid}",
	"rate limiter allowed key={ip} remaining={i} window=60s",
	"retrying after backoff operation={w} attempt={i} delay={dur}",
	"started worker pool={w} size={i}",
	"reconciled {w} {w}/{w}-{h8} generation={i} duration={dur}",
}

var debugMsgs = []string{
	"entering handler={w}.{w} request_id={uuid}", "decoded request body size={bytes} content_type=application/json",
	"sql statement executed args={n},{n} rows_affected={i}", "cache lookup key={w}:{n} shard={i} found=true", "gc pause={dur} heap={bytes}",
	"span finished trace_id={h32} span_id={h16} name={w}.{w} duration={dur}", "lock acquired key={w}:{n} wait={dur}",
}

var warnMsgs = []string{
	"slow request method={method} path={path} duration={dur} threshold=1s",
	"retrying request after error err=\"{err}\" attempt={i} backoff={dur}",
	"upstream returned status={status} upstream={w}-{w} path={path}",
	"queue depth above threshold queue={w} depth={n} threshold=10000",
	"deprecated api used path={path} client={w}-{h8} replacement=/api/v2/{w}s",
	"connection pool nearly exhausted pool={w} in_use={i} max=100",
	"clock skew detected peer={ip} skew={dur}",
	"cache eviction rate high cache={w} evictions_per_sec={n}",
	"failed to refresh token user={user} err=\"{err}\", using cached token",
	"partial failure processing batch failed={i} total={i} first_error=\"{err}\"",
	"certificate for {w}.example.com expires in {i} days",
	"disk usage {i}% on /var/lib/{w}",
}

var errMsgs = []string{
	"request failed method={method} path={path} status=500 duration={dur} err=\"{err}\"",
	"failed to process message topic={w}.{w} partition={i} offset={N} err=\"{err}\"",
	"query failed statement=\"{sql}\" err=\"{err}\"",
	"failed to call upstream upstream={w}-{w} err=\"{err}\" duration={dur}",
	"panic recovered in handler={w}.{w} err=\"runtime error: index out of range [{i}] with length {i}\"",
	"unable to write to {w} store key={w}:{n} err=\"{err}\"",
	"transaction rolled back tx={h16} err=\"{err}\"",
	"job failed job={w}-{w} id={uuid} attempt={i} err=\"{err}\"",
	"authentication failed user={user} ip={ip} reason=\"{err}\"",
	"failed to deliver webhook target=https://hooks.example.com/{w}/{h8} err=\"{err}\"",
	"giving up after {i} attempts operation={w} err=\"{err}\"",
	"unhandled exception in {w}.{w}: {err}",
}

// Messages of the Kubernetes components and of databases, whose lines are not in the application style.
var klogMsgs = []string{
	"\"SyncLoop (PLEG): event for pod\" pod=\"{w}/{w}-{h8}-{h8}\" event=ContainerStarted data={h32}",
	"\"Syncing pod\" pod=\"{w}/{w}-{h8}\" podUID=\"{uuid}\"",
	"\"Probe succeeded\" probeType=\"Readiness\" pod=\"{w}/{w}-{h8}\" podUID=\"{uuid}\" containerName=\"{w}\"",
	"\"Probe failed\" probeType=\"Liveness\" pod=\"{w}/{w}-{h8}\" podUID=\"{uuid}\" containerName=\"{w}\" probeResult=\"failure\" output=\"HTTP probe failed with statuscode: 503\"",
	"\"Event occurred\" object=\"{w}/{w}-{h8}\" fieldPath=\"spec.containers[0]\" kind=\"Pod\" apiVersion=\"v1\" type=\"Normal\" reason=\"Pulled\" message=\"Container image already present on machine\"",
	"\"Successfully synced\" key=\"{w}/{w}-{h8}\"",
	"\"Reconciler: start to sync state\"",
	"\"Updating status for pod\" pod=\"{w}/{w}-{h8}\" statusVersion={i} status=\"ready\"",
	"\"Volume is already mounted to pod, but remount was requested\" pod=\"{w}/{w}-{h8}\" volume=\"{w}-token-{h8}\"",
	"\"Error syncing pod, skipping\" err=\"{err}\" pod=\"{w}/{w}-{h8}\" podUID=\"{uuid}\"",
}

var pgMsgs = []string{
	"LOG:  duration: {dur} ms  statement: {sql}",
	"LOG:  duration: {dur} ms  execute <unnamed>: {sql}",
	"LOG:  checkpoint starting: time",
	"LOG:  checkpoint complete: wrote {n} buffers ({i}.{i}%); 0 WAL file(s) added, 0 removed, {i} recycled; write={i}.{n} s, sync=0.{n} s, total={i}.{n} s",
	"LOG:  connection received: host={ip} port={port}",
	"LOG:  connection authorized: user={w} database={w} SSL enabled (protocol=TLSv1.3, cipher=TLS_AES_256_GCM_SHA384, bits=256)",
	"LOG:  disconnection: session time: 0:{i}:{i}.{n} user={w} database={w} host={ip} port={port}",
	"ERROR:  duplicate key value violates unique constraint \"{w}_{w}_key\"\nDETAIL:  Key ({w})=({n}) already exists.\nSTATEMENT:  {sql}",
	"LOG:  automatic vacuum of table \"{w}.public.{w}s\": index scans: 1, pages: 0 removed, {n} remain, tuples: {n} removed, {n} remain",
}

var loggers = []string{
	"http.server", "grpc.interceptor", "db.pool", "kafka.consumer", "kafka.producer", "cache.redis", "auth.session", "billing.invoice",
	"scheduler", "worker.pool", "api.router", "storage.s3", "search.indexer", "notify.email", "audit", "metrics.exporter", "config.watcher",
}

var javaPackages = []string{"com.acme.orders", "com.acme.billing", "com.acme.catalog", "io.netty.channel", "org.springframework.web.servlet", "org.apache.kafka.clients", "com.zaxxer.hikari", "reactor.core.publisher"}

var javaClasses = []string{"OrderService", "PaymentGateway", "InventoryClient", "KafkaListener", "RequestDispatcher", "ConnectionPool", "CatalogRepository", "SessionManager", "RetryTemplate", "JsonCodec"}

var javaMethods = []string{"process", "handle", "execute", "invoke", "dispatch", "doFilter", "submit", "apply", "run", "call", "lambda$handle$0", "onMessage", "doGet", "doPost"}

var regions = []string{"us-east-1", "us-west-2", "eu-west-1", "eu-central-1", "ap-southeast-1", "us-east-2"}

var jsonKeys = []string{"id", "name", "type", "status", "owner", "region", "version", "created_at", "updated_at", "email", "plan", "quantity", "currency", "total", "source", "tags", "labels", "attempts", "latency_ms", "retry", "flags", "score", "country", "device", "channel"}
