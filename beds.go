package beds

import (
	"github.com/antonybholmes/go-dna"
	"github.com/antonybholmes/go-seqs"
	_ "github.com/mattn/go-sqlite3"
)

// const MAGIC_NUMBER_OFFSET_BYTES = 0
// const BIN_SIZE_OFFSET_BYTES = MAGIC_NUMBER_OFFSET_BYTES + 4
// const BIN_WIDTH_OFFSET_BYTES = BIN_SIZE_OFFSET_BYTES + 4
// const N_BINS_OFFSET_BYTES = BIN_WIDTH_OFFSET_BYTES + 4
// const BINS_OFFSET_BYTES = N_BINS_OFFSET_BYTES + 4

type (
	BedRegion struct {
		Location *dna.Location `json:"loc"`
		Name     string        `json:"name,omitempty"`
		Tags     []seqs.Tag    `json:"tags,omitempty"`
		Score    float64       `json:"score,omitempty"`
	}

	SampleBedRegions struct {
		Sample  string       `json:"sample"`
		Regions []*BedRegion `json:"regions"`
	}

	BedSample struct {
		Id          string     `json:"id"`
		Technology  string     `json:"technology"`
		Genome      string     `json:"genome"`
		Assembly    string     `json:"assembly"`
		Institution string     `json:"institution"`
		Dataset     string     `json:"dataset"`
		Name        string     `json:"name"`
		Type        string     `json:"type"`
		Url         string     `json:"url"`
		Tags        []seqs.Tag `json:"tags,omitempty"`
		Regions     int        `json:"regions"`
	}
)
