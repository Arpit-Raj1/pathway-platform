if your machine does not have gpu or facing issues when building news-gold-pipeline due to its huge size 
replace 
```
  news-gold-pipeline:
    build:
      context: ./news-data-pipeline
      dockerfile: Dockerfile
    container_name: gdelt-gold-pipeline
```
with 
``` 
  news-gold-pipeline:
    build:
      context: ./news-data-pipeline
      dockerfile: Dockerfile.gold
    container_name: gdelt-gold-pipeline
```

in pathway-platform/docker-compose.yml