package consensus

import "testing"

func TestMajority(t *testing.T) {
	tests := []struct {
		clusterSize int
		want        int
		wantErr bool
	}{
		{clusterSize: 1, want: 1},
		{clusterSize: 3, want: 2},
		{clusterSize: 5, want: 3},
		{clusterSize: 4, want:3},
		{clusterSize: 0, wantErr:true},
	}

	for _, tt := range tests {
		got, err := majority(tt.clusterSize)
		if tt.wantErr{
			if err == nil {
				t.Errorf("majority(%d) succeeded, want an error", tt.clusterSize)
		}
		continue
		}
		if err != nil {
			t.Errorf("majority(%d) returned an unexpected error: %v", tt.clusterSize, err)
			continue
		}

		if got != tt.want {
			t.Errorf("majority(%d) = %d, want %d", tt.clusterSize, got, tt.want)
		}
	}
}

func TestFiveNodeQuorum(t *testing.T) {
	const configuredSize = 5
	required,_ := majority(configuredSize)

	t.Run("three votes form a quorum", func(t *testing.T) {
		if votes := 3; votes < required {
			t.Errorf("%d votes fell short of the quorum of %d", votes, required)
		}
	})

	t.Run("two votes fall short", func(t *testing.T) {
		if votes := 2; votes >= required {
			t.Errorf("%d votes reached the quorum of %d", votes, required)
		}
	})
}
