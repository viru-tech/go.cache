package go_cache

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

//nolint:gochecknoglobals
var (
	// cacheUpdateHistogram is used to measure cache update time and errors.
	cacheUpdateHistogram *prometheus.HistogramVec

	defaultCacheUpdateHistogramOpts = prometheus.HistogramOpts{
		Name:    "cache_update_seconds",
		Help:    "Histogram of cache update (seconds)",
		Buckets: []float64{1, 2, 3, 5, 7, 10, 15, 20, 30},
	}
)

// HistogramOption configures Histogram metrics.
type HistogramOption func(*prometheus.HistogramOpts)

// WithHistogramBuckets sets custom buckets for histogram.
func WithHistogramBuckets(buckets []float64) HistogramOption {
	return func(o *prometheus.HistogramOpts) {
		o.Buckets = buckets
	}
}

// WithHistogramServiceName sets passed serviceName as const
// label "service" for histogram.
func WithHistogramServiceName(serviceName string) HistogramOption {
	return func(o *prometheus.HistogramOpts) {
		if o.ConstLabels == nil {
			o.ConstLabels = prometheus.Labels{}
		}
		o.ConstLabels["service"] = serviceName
	}
}

// RegisterCacheUpdateHistogram registers prometheus histogram
// to measure cache update time.
func RegisterCacheUpdateHistogram(opts ...HistogramOption) {
	cacheUpdateHistogramOpts := defaultCacheUpdateHistogramOpts
	for _, o := range opts {
		o(&cacheUpdateHistogramOpts)
	}

	cacheUpdateHistogram = promauto.NewHistogramVec(
		cacheUpdateHistogramOpts,
		[]string{"cache_name", "error"},
	)
}

func observeCacheUpdateHistogram(cacheName, err string, value float64) {
	if cacheUpdateHistogram != nil {
		cacheUpdateHistogram.
			WithLabelValues(cacheName, err).
			Observe(value)
	}
}
