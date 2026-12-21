.PHONY: kind_create kind_cluster kind_install kind_test test

kind_create: kind_cluster
	deploy/kind/install.sh

kind_cluster:
	deploy/kind/cluster.sh

kind_install:
	deploy/kind/install.sh

kind_test:
	deploy/kind/test.sh

test:
	python3 scripts/test.py
