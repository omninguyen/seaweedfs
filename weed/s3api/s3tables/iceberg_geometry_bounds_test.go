package s3tables

import (
	"encoding/binary"
	"fmt"
	"math"
	"testing"

	"github.com/parquet-go/parquet-go/format"
)

type geoBox struct{ xmin, ymin, xmax, ymax float64 }

func (b geoBox) String() string {
	return fmt.Sprintf("(%g %g, %g %g)", b.xmin, b.ymin, b.xmax, b.ymax)
}

// decodeXYBound reads a geometry bound's x and y without the checks of
// DecodeGeoPoint, so a test sees what was written.
func decodeXYBound(t *testing.T, b []byte) (float64, float64) {
	t.Helper()
	if len(b) < 16 {
		t.Fatalf("geometry bound of %d bytes, want 16", len(b))
	}
	return math.Float64frombits(binary.LittleEndian.Uint64(b)), math.Float64frombits(binary.LittleEndian.Uint64(b[8:]))
}

func TestGeometryBoundsAggregation(t *testing.T) {
	stats := func(xmin, ymin, xmax, ymax float64) format.GeospatialStatistics {
		return format.GeospatialStatistics{BBox: format.BoundingBox{XMin: xmin, XMax: xmax, YMin: ymin, YMax: ymax}, GeoSpatialTypes: []int32{1}}
	}
	type chunk struct {
		gs            format.GeospatialStatistics
		values, nulls int64
	}
	for _, tc := range []struct {
		name   string
		chunks []chunk
		want   *geoBox
	}{
		{"one", []chunk{{stats(1, 2, 3, 4), 5, 0}}, &geoBox{1, 2, 3, 4}},
		{"union", []chunk{{stats(1, 2, 3, 4), 5, 0}, {stats(-1, 3, 2, 9), 5, 1}}, &geoBox{-1, 2, 3, 9}},
		{"nulls only constrain nothing", []chunk{{stats(1, 2, 3, 4), 5, 0}, {format.GeospatialStatistics{}, 4, 4}}, &geoBox{1, 2, 3, 4}},
		{"values without statistics", []chunk{{stats(1, 2, 3, 4), 5, 0}, {format.GeospatialStatistics{}, 4, 1}}, nil},
		{"NaN", []chunk{{stats(1, math.NaN(), 3, 4), 5, 0}}, nil},
		{"infinity", []chunk{{stats(1, 2, math.Inf(1), 4), 5, 0}}, nil},
		{"inverted", []chunk{{stats(3, 2, 1, 4), 5, 0}}, nil},
		{"nothing", nil, nil},
	} {
		var g geometryBounds
		for _, c := range tc.chunks {
			g.add(c.gs, c.values, c.nulls)
		}
		lo, hi, ok := g.encoded()
		if tc.want == nil {
			if ok {
				t.Errorf("%s: bound given, want none", tc.name)
			}
			continue
		}
		if !ok {
			t.Errorf("%s: no bound, want %s", tc.name, tc.want)
			continue
		}
		x0, y0 := decodeXYBound(t, lo)
		x1, y1 := decodeXYBound(t, hi)
		if got := (geoBox{x0, y0, x1, y1}); got != *tc.want {
			t.Errorf("%s: bound %s, want %s", tc.name, got, tc.want)
		}
	}
}
