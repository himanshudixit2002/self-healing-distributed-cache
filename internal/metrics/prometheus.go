package metrics

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Registry wraps Prometheus collectors for the cache node.
type Registry struct {
	hits         prometheus.Counter
	misses       prometheus.Counter
	writes       prometheus.Counter
	deletes      prometheus.Counter
	healEvents   prometheus.Counter
	clusterNodes prometheus.Gauge
	storeItems   prometheus.Gauge
	storeBytes   prometheus.Gauge
}

// NewRegistry registers cache metrics.
func NewRegistry() *Registry {
	r := &Registry{
		hits: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "shcache_hits_total",
			Help: "Total cache hits",
		}),
		misses: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "shcache_misses_total",
			Help: "Total cache misses",
		}),
		writes: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "shcache_writes_total",
			Help: "Total successful writes",
		}),
		deletes: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "shcache_deletes_total",
			Help: "Total deletes",
		}),
		healEvents: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "shcache_heal_events_total",
			Help: "Total self-healing events emitted",
		}),
		clusterNodes: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "shcache_cluster_nodes",
			Help: "Alive nodes in the cluster",
		}),
		storeItems: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "shcache_store_items",
			Help: "Items in local store",
		}),
		storeBytes: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "shcache_store_bytes",
			Help: "Bytes used by local store",
		}),
	}
	prometheus.MustRegister(r.hits, r.misses, r.writes, r.deletes, r.healEvents, r.clusterNodes, r.storeItems, r.storeBytes)
	return r
}

func (r *Registry) Handler() http.Handler {
	return promhttp.Handler()
}

func (r *Registry) Hit()        { r.hits.Inc() }
func (r *Registry) Miss()       { r.misses.Inc() }
func (r *Registry) WriteOK()    { r.writes.Inc() }
func (r *Registry) DeleteOK()   { r.deletes.Inc() }
func (r *Registry) HealEvent()  { r.healEvents.Inc() }
func (r *Registry) SetNodes(n int) { r.clusterNodes.Set(float64(n)) }
func (r *Registry) SetStore(items int, bytes int64) {
	r.storeItems.Set(float64(items))
	r.storeBytes.Set(float64(bytes))
}
