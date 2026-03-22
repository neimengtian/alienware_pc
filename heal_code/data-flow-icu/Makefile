.PHONY: clean lint requirements lutest utest ptest stest debug prun val

#################################################################################
# GLOBALS                                                                       #
#################################################################################

PROJECT_DIR := $(shell dirname $(realpath $(lastword $(MAKEFILE_LIST))))
UNAME := $(shell uname -s)
IMAGE_VER := "dataflow-icu:0.0.1" # 当前最新的镜像
PERSISTENT_HOT_DB := "mysql+mysqldb://root:bigdata@192.168.1.203:3308/persistence_hot?charset=utf8" # 用于测试的DB
APP_DB := "mysql+mysqldb://root:bigdata@192.168.1.203:3308/pbm_app?charset=utf8" # 用于测试的DB
URL_S3 := "http://192.168.1.203:9001" # 用于存放报告的s3路径



ifeq ($(UNAME),Darwin)
RUN := "cd $(PROJECT_DIR)/ms; python3.6 model_run.py test "
else ifneq (, $(wildcard /etc/redhat-release))
RUN := "docker run -i -t -e ENV=debug -e LC_ALL=C.UTF-8 -e LANG=C.UTF-8 -v $(PWD)/ms:/opt --name ms_off --rm -m 2g -c 2048 $(IMAGE_VER) python3 model_run.py test "
endif
#################################################################################
# COMMANDS                                                                      #
#################################################################################

## Install Python Dependencies
requirements: test_environment
	$(PYTHON_INTERPRETER) -m pip install -U pip setuptools wheel
	$(PYTHON_INTERPRETER) -m pip install -r requirements.txt

## Unit test
utest:
	eval $(RUN) --test_type trans --ptn inference
	eval $(RUN) --test_type trans --ptn flows
	eval $(RUN) --test_type anemia --ptn inference
	eval $(RUN) --test_type anemia --ptn flows
	eval $(RUN) --test_type autob --ptn inference
	eval $(RUN) --test_type autob --ptn flows
	eval $(RUN) --test_type recyb --ptn inference
	eval $(RUN) --test_type recyb --ptn flows

## Performance test
ptest:
	docker run -i -d -e ENV=perf -e LC_ALL=C.UTF-8 -e LANG=C.UTF-8 -e LOG_FILE='ms.log' -v $(PWD)/ms:/opt --name ms_off --rm -m 8g -c 2048 $(IMAGE_VER) python3 model_run.py run --mode off
	docker run -i -d -e ENV=perf -e LC_ALL=C.UTF-8 -e LANG=C.UTF-8 -e FORCE_DISABLE_TRANS=1 -e FORCE_DISABLE_ANEMIA=1 -v $(PWD)/ms:/opt --name ms_sim --rm $(IMAGE_VER) python3 model_run.py sim --nb 2000 --ints 30 --inte 180

## Smoke test
stest:
	docker run -i -d -e ENV=smoke -e LC_ALL=C.UTF-8 -e LANG=C.UTF-8 -v $(PWD)/ms:/opt --name ms_sim --rm $(IMAGE_VER) python3 model_run.py sim
	docker run -i -t -e ENV=smoke -e LC_ALL=C.UTF-8 -e LANG=C.UTF-8 -e REDIS_HOST=192.168.1.203 -e DISABLE_OP_TIME_FLT=1 -v $(PWD)/ms:/opt --name ms_off --rm -m 2g -c 2048 $(IMAGE_VER) python3 model_run.py run --mode off

prun:
	docker run -i -d -e LC_ALL=C.UTF-8 -e LANG=C.UTF-8 -e ENV=itest -v $(PWD)/ms:/opt --name ms_off --rm -m 8g -c 2048 $(IMAGE_VER) python3 model_run.py run --mode off
dy:
	docker run -it -e ENV=dy -e LC_ALL=C.UTF-8 -e LANG=C.UTF-8 -v $(PWD)/ms:/dy --rm $(IMAGE_VER) /bin/bash

dengyuan:
	docker run -it -e ENV=dengyuan -e LC_ALL=C.UTF-8 -e LANG=C.UTF-8 -v $(PWD)/ms:/dengyuan --rm $(IMAGE_VER) /bin/bash

zhangtian:
	docker run -it -e ENV=zhangtian -e LC_ALL=C.UTF-8 -e LANG=C.UTF-8 -v $(PWD)/ms:/zhangtian --rm $(IMAGE_VER) /bin/bash

syb:
	docker run -it -e ENV=dy -e LC_ALL=C.UTF-8 -e LANG=C.UTF-8 -v $(PWD)/ms:/syb $(IMAGE_VER) /bin/bash

sepsis:
	docker run -it -e ENV=sepsis -e LC_ALL=C.UTF-8 -e LANG=C.UTF-8 -v $(PWD)/ms:/opt $(IMAGE_VER) /bin/bash	

## Debug entrance
debug:
	docker run -it -e ENV=debug -e LC_ALL=C.UTF-8 -e LANG=C.UTF-8 -v $(PWD)/ms:/opt $(IMAGE_VER) /bin/bash

## Validate data on field entrance
val:
	docker run -it --rm -e ENV=swprod -e LC_ALL=C.UTF-8 -e LANG=C.UTF-8 --cpus=6 --memory=8g -e AWS_ENDPOINT=$(URL_S3) -e INPUT_SQLALCHEMY_DATABASE_URI=$(PERSISTENT_HOT_DB) -e OUTPUT_SQLALCHEMY_DATABASE_URI=$(APP_DB) -e DISABLE_OP_TIME_FLT=1 $(IMAGE_VER) /bin/bash

## Delete all compiled Python files
clean:
	find . -type f -name "*.py[co]" -delete
	find . -type d -name "__pycache__" -delete

## Lint using flake8
lint:
	flake8 src

#################################################################################
# Self Documenting Commands                                                     #
#################################################################################

.DEFAULT_GOAL := help

# Inspired by <http://marmelab.com/blog/2016/02/29/auto-documented-makefile.html>
# sed script explained:
# /^##/:
# 	* save line in hold space
# 	* purge line
# 	* Loop:
# 		* append newline + line to hold space
# 		* go to next line
# 		* if line starts with doc comment, strip comment character off and loop
# 	* remove target prerequisites
# 	* append hold space (+ newline) to line
# 	* replace newline plus comments by `---`
# 	* print line
# Separate expressions are necessary because labels cannot be delimited by
# semicolon; see <http://stackoverflow.com/a/11799865/1968>
.PHONY: help
help:
	@echo "$$(tput bold)Available rules:$$(tput sgr0)"
	@echo
	@sed -n -e "/^## / { \
		h; \
		s/.*//; \
		:doc" \
		-e "H; \
		n; \
		s/^## //; \
		t doc" \
		-e "s/:.*//; \
		G; \
		s/\\n## /---/; \
		s/\\n/ /g; \
		p; \
	}" ${MAKEFILE_LIST} \
	| LC_ALL='C' sort --ignore-case \
	| awk -F '---' \
		-v ncol=$$(tput cols) \
		-v indent=19 \
		-v col_on="$$(tput setaf 6)" \
		-v col_off="$$(tput sgr0)" \
	'{ \
		printf "%s%*s%s ", col_on, -indent, $$1, col_off; \
		n = split($$2, words, " "); \
		line_length = ncol - indent; \
		for (i = 1; i <= n; i++) { \
			line_length -= length(words[i]) + 1; \
			if (line_length <= 0) { \
				line_length = ncol - indent - length(words[i]) - 1; \
				printf "\n%*s ", -indent, " "; \
			} \
			printf "%s ", words[i]; \
		} \
		printf "\n"; \
	}' \
	| more $(shell test $(shell uname) = Darwin && echo '--no-init --raw-control-chars')
