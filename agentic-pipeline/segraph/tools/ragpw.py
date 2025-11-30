# ragpw_server.py
import pathway as pw
from pathway.stdlib.indexing.nearest_neighbors import BruteForceKnnFactory
from pathway.xpacks.llm.document_store import DocumentStore
from pathway.xpacks.llm.embedders import SentenceTransformerEmbedder
from pathway.xpacks.llm.splitters import TokenCountSplitter
from pathway.io.http import PathwayWebserver

class LiveRAGServer:
    def __init__(self, data_dir="./rag_data", model_name="all-MiniLM-L6-v2", port=8011):
        """Continuous RAG service with live indexing and HTTP query interface."""
        self.data_dir = data_dir
        self.port = port
        # pw_persistence.restore_state("./rag_checkpoints")

        # Schema
        class ArticleSchema(pw.Schema):
            title: str
            url: str
            date: str | None
            body: str | None
            source: str | None
            image: str | None
            publish_date: str | None
            text: str
            authors: list[str] | None
            top_image: str | None
            keywords: list[str] | None
            summary: str | None

        # Read and watch dir
        docs = pw.io.fs.read(
            data_dir,
            format="json",
            schema=ArticleSchema,
            with_metadata=True,
        )

        # Pathway expects a `data` column
        documents = docs.select(
            data=pw.this.text,
            _metadata=pw.this._metadata,
        )

        # Define rag comps
        splitter = TokenCountSplitter(min_tokens=30, max_tokens=300, encoding_name="cl100k_base")
        embedder = SentenceTransformerEmbedder(model=model_name, device="cpu")
        retriever_factory = BruteForceKnnFactory(embedder=embedder)

        self.store = DocumentStore(
            docs=documents,
            retriever_factory=retriever_factory,
            parser=None,  # skip parser
            splitter=splitter,
        )

        # Set up server
        self.webserver = PathwayWebserver(host="0.0.0.0", port=port)

        class QuerySchema(pw.Schema):
            messages: str  # the query text

        queries, writer = pw.io.http.rest_connector(
            webserver=self.webserver,
            schema=QuerySchema,
            route="/query",  # explicit endpoint
            autocommit_duration_ms=50,
            delete_completed_queries=False,
        )

        # Process query
        formatted = queries.select(
            query=pw.this.messages,
            k=3,
            metadata_filter=None,
            filepath_globpattern=None,
        )

        retrieved = self.store.retrieve_query(formatted)
        responses = retrieved.select(result=pw.this.result)
        writer(responses)

    def run(self):
        print(f"Running on http://localhost:{self.port}")
        print(f"Watching directory: {self.data_dir}")
        backend = pw.persistence.Backend.filesystem("./rag_checkpoints")
        config = pw.persistence.Config(backend, snapshot_interval_ms=5000)

        # Run with persistence
        # pw.run(config=config)
        pw.run(persistence_config=config)


if __name__ == "__main__":
    rag_server = LiveRAGServer(data_dir="./rag_data")
    rag_server.run()
