.DEFAULT_GOAL := up
CONFIG ?= baseline
CONCURRENCY ?= 4
run = docker compose exec -T app python

.env:
	@python3 -c 'import secrets; print("\n".join(k+"="+secrets.token_hex(20) for k in "DB_PASS TOKEN_ALICE TOKEN_ANTON TOKEN_BORIS TOKEN_OLGA TEST_KEY".split()))' > .env
	@chmod 600 .env
up: .env
	docker compose build db desk
	docker compose up -d --wait
	$(MAKE) seed
health:
	$(run) cli.py health
seed:
	$(run) -c 'import rag,desk; desk.init(); print(rag.seed())'
test:
	$(run) tools/validate_data.py
	$(run) -m unittest -v
eval:
	$(run) bench.py $@ $(CONFIG)
load:
	$(run) bench.py load $(CONFIG) $(CONCURRENCY)
down:
	docker compose down
clean:
	docker compose down -v
model:
	uv run --python 3.12 --with mlx-lm==0.28.3 --with mlx==0.33.0 --with transformers==4.57.1 \
		mlx_lm.server --model Qwen/Qwen3-0.6B --port 18451 --chat-template-args '{"enable_thinking":false}'

.PHONY: up health seed test eval load down clean model
