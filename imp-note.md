use 
```bash 
docker network create gdelt-shared-network
```
if ``` gdelt-shared-network:
    # driver: bridge
    external: true```

if you receive any error of the type 
```
(.venv) soumyayotimohanta@soumyajyoti:pathway-vector-db/firecrawl-webscraper ‹pw-vec-db-implememtation›$ docker compose up -d
WARN[0000] The "PROXY_SERVER" variable is not set. Defaulting to a blank string. 
WARN[0000] The "PROXY_USERNAME" variable is not set. Defaulting to a blank string. 
WARN[0000] The "PROXY_PASSWORD" variable is not set. Defaulting to a blank string. 
WARN[0000] The "BLOCK_MEDIA" variable is not set. Defaulting to a blank string. 
WARN[0000] The "PROXY_USERNAME" variable is not set. Defaulting to a blank string. 
WARN[0000] The "SUPABASE_SERVICE_TOKEN" variable is not set. Defaulting to a blank string. 
WARN[0000] The "SERPER_API_KEY" variable is not set. Defaulting to a blank string. 
WARN[0000] The "PROXY_SERVER" variable is not set. Defaulting to a blank string. 
WARN[0000] The "SLACK_WEBHOOK_URL" variable is not set. Defaulting to a blank string. 
WARN[0000] The "TEST_API_KEY" variable is not set. Defaulting to a blank string. 
WARN[0000] The "SUPABASE_URL" variable is not set. Defaulting to a blank string. 
WARN[0000] The "LOGGING_LEVEL" variable is not set. Defaulting to a blank string. 
WARN[0000] The "SEARXNG_CATEGORIES" variable is not set. Defaulting to a blank string. 
WARN[0000] The "POSTHOG_HOST" variable is not set. Defaulting to a blank string. 
WARN[0000] The "SELF_HOSTED_WEBHOOK_URL" variable is not set. Defaulting to a blank string. 
WARN[0000] The "SUPABASE_ANON_TOKEN" variable is not set. Defaulting to a blank string. 
WARN[0000] The "SEARXNG_ENGINES" variable is not set. Defaulting to a blank string. 
WARN[0000] The "OPENAI_BASE_URL" variable is not set. Defaulting to a blank string. 
WARN[0000] The "SEARCHAPI_API_KEY" variable is not set. Defaulting to a blank string. 
WARN[0000] The "PROXY_PASSWORD" variable is not set. Defaulting to a blank string. 
WARN[0000] The "SEARXNG_ENDPOINT" variable is not set. Defaulting to a blank string. 
WARN[0000] The "OPENAI_API_KEY" variable is not set. Defaulting to a blank string. 
WARN[0000] The "MODEL_NAME" variable is not set. Defaulting to a blank string. 
WARN[0000] The "MODEL_EMBEDDING_NAME" variable is not set. Defaulting to a blank string. 
WARN[0000] The "OLLAMA_BASE_URL" variable is not set. Defaulting to a blank string. 
WARN[0000] The "POSTHOG_API_KEY" variable is not set. Defaulting to a blank string. 
WARN[0000] The "TEST_API_KEY" variable is not set. Defaulting to a blank string. 
WARN[0000] The "POSTHOG_API_KEY" variable is not set. Defaulting to a blank string. 
WARN[0000] The "SUPABASE_ANON_TOKEN" variable is not set. Defaulting to a blank string. 
WARN[0000] The "SELF_HOSTED_WEBHOOK_URL" variable is not set. Defaulting to a blank string. 
WARN[0000] The "SERPER_API_KEY" variable is not set. Defaulting to a blank string. 
WARN[0000] The "SEARCHAPI_API_KEY" variable is not set. Defaulting to a blank string. 
WARN[0000] The "LOGGING_LEVEL" variable is not set. Defaulting to a blank string. 
WARN[0000] The "OPENAI_API_KEY" variable is not set. Defaulting to a blank string. 
WARN[0000] The "OLLAMA_BASE_URL" variable is not set. Defaulting to a blank string. 
WARN[0000] The "POSTHOG_HOST" variable is not set. Defaulting to a blank string. 
WARN[0000] The "SUPABASE_URL" variable is not set. Defaulting to a blank string. 
WARN[0000] The "PROXY_PASSWORD" variable is not set. Defaulting to a blank string. 
WARN[0000] The "SEARXNG_ENGINES" variable is not set. Defaulting to a blank string. 
WARN[0000] The "MODEL_NAME" variable is not set. Defaulting to a blank string. 
WARN[0000] The "MODEL_EMBEDDING_NAME" variable is not set. Defaulting to a blank string. 
WARN[0000] The "SLACK_WEBHOOK_URL" variable is not set. Defaulting to a blank string. 
WARN[0000] The "PROXY_USERNAME" variable is not set. Defaulting to a blank string. 
WARN[0000] The "SEARXNG_ENDPOINT" variable is not set. Defaulting to a blank string. 
WARN[0000] The "OPENAI_BASE_URL" variable is not set. Defaulting to a blank string. 
WARN[0000] The "SUPABASE_SERVICE_TOKEN" variable is not set. Defaulting to a blank string. 
WARN[0000] The "PROXY_SERVER" variable is not set. Defaulting to a blank string. 
WARN[0000] The "SEARXNG_CATEGORIES" variable is not set. Defaulting to a blank string. 
[+] Running 1/1
 ✔ Network firecrawl_backend  Created                                                                                                                                                                       0.0s 
network gdelt-shared-network declared as external, but could not be found
```