CONFIG ?= baseline
CONCURRENCY ?= 4

.PHONY: up health seed test dev eval load down clean switch

up health seed test dev eval load down clean switch:
	python run.py $@ $(CONFIG) $(CONCURRENCY)
