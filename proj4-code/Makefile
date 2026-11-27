# SPDX-FileCopyrightText: 2026 John Kolb <jhkolb@umn.edu>
# SPDX-License-Identifier: GPL-3.0-or-later
AN = proj4
SHELL = /bin/bash
CWD = $(shell pwd | sed 's/.*\///g')

# Tests use consecutive ports starting from this one
# Run 'make test port_base=<port>' to use different ports
port_base ?= 2000
export PORT0 := $(port_base)
export PORT1 := $(shell echo $$(($(port_base) + 1)))
export PORT2 := $(shell echo $$(($(port_base) + 2)))
export PORT3 := $(shell echo $$(($(port_base) + 3)))
export PORT4 := $(shell echo $$(($(port_base) + 4)))
export PORT5 := $(shell echo $$(($(port_base) + 5)))
export PORT6 := $(shell echo $$(($(port_base) + 6)))

.PHONY: all test clean clean-tests zip help

all: federated_pb2.py federated_pb2_grpc.py

federated_pb2.py federated_pb2_grpc.py &: federated.proto
	python3 -m grpc_tools.protoc -I. --pyi_out=. --python_out=. --grpc_python_out=. $^

ifdef testnum
test: federated_pb2.py federated_pb2_grpc.py
	testius test_cases/tests.json -v -n $(testnum)
else
test: federated_pb2.py federated_pb2_grpc.py
	testius test_cases/tests.json
endif

clean:
	rm -rf federated_pb2.py federated_pb2_grpc.py *.pyi __pycache__

clean-tests:
	rm -rf test_results

zip: clean clean-tests
	rm -f $(AN)-code.zip
	cd .. && zip "$(CWD)/$(AN)-code.zip" -r "$(CWD)" -x "$(CWD)/test_cases/*" "$(CWD)/worker_driver.py" "$(CWD)/owners_check.py"
	@echo Zip created in $(AN)-code.zip
	@if (( $$(stat -c '%s' $(AN)-code.zip) > 10*(2**20) )); then echo "WARNING: $(AN)-code.zip seems REALLY big, check there are no abnormally large test files"; du -h $(AN)-code.zip; fi
	@if (( $$(unzip -t $(AN)-code.zip | wc -l) > 256 )); then echo "WARNING: $(AN)-code.zip has 256 or more files in it which may cause submission problems"; fi

help:
	@echo 'Typical usage is:'
	@echo '  > make                          # generate gRPC code from federated.proto'
	@echo '  > make clean                    # remove generated code'
	@echo '  > make zip                      # create a zip file for submission'
	@echo '  > make test                     # run all tests'
	@echo '  > make test testnum=5           # run test #5 only'
	@echo '  > make test port_base=5000      # run tests using ports starting from 5000'
	@echo '  > make clean-tests              # remove all test results'
