package consensus

import "errors"

// majority counts the full configured cluster, including offline nodes
func majority(clusterSize int) (int, error) {
	if clusterSize < 1{
		return 0, errors.New("cluster size can't be less than 1")
	}
	return clusterSize/2 + 1,nil
}
