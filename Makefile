.PHONY: up down test explain logs

LOCK = flock /tmp/datastride-heavy.lock

up:
	$(LOCK) docker compose up --build -d --wait

down:
	$(LOCK) docker compose down

test:
	$(LOCK) docker compose run --rm --build tests pytest $(T)

explain:
	$(LOCK) docker compose run --rm --build tests python -m scripts.explain_proof

logs:
	docker compose logs -f api worker
