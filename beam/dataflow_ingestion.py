import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
import io
import os
import numpy as np
import tiktoken
from dotenv import load_dotenv
from openai import OpenAI
from pypdf import PdfReader
from sqlalchemy import create_engine, text

load_dotenv()
api_key = os.getenv("OPENAI_API_KEY")

# --- Configuration ---
OPENAI_API_KEY = api_key
DB_NAME = "postgres"
USER = "postgres"
PASSWORD = "password"


# --- Transformation Logic ---
class ExtractAndEmbedDoFn(beam.DoFn):
    def setup(self):
        self.client = OpenAI(api_key=OPENAI_API_KEY)
        self.model = "text-embedding-3-small"
        self.encoding = tiktoken.encoding_for_model(self.model)

    def process(self, element):
        # Element is a tuple: (filename, binary_content)
        file_name, file_bytes = element

        # FIXED: Removed the incorrect dictionary access that was crashing the worker
        print(f"Processing: {file_name}")

        try:
            reader = PdfReader(io.BytesIO(file_bytes))
            content = " ".join([p.extract_text() for p in reader.pages if p.extract_text()])
            if not content or not content.strip():
                print(f"Skipping {file_name}: No text content found.")
                return
        except Exception as e:
            print(f"Error reading {file_name}: {e}")
            return

        # Generate Embeddings
        tokens = self.encoding.encode(content)
        max_tokens = 8000

        if len(tokens) <= max_tokens:
            res = self.client.embeddings.create(input=[content], model=self.model)
            embedding = res.data[0].embedding
        else:
            chunks = [tokens[i:i + max_tokens] for i in range(0, len(tokens), max_tokens)]
            chunk_vectors = [self.client.embeddings.create(input=[c], model=self.model).data[0].embedding for c in
                             chunks]
            embedding = np.mean(chunk_vectors, axis=0).tolist()

        # Format strictly for the AlloyDB 'vector' type
        embedding_str = f"[{','.join(map(str, embedding))}]"

        # Yield the final dictionary for the WriteToAlloyDB step
        yield {
            'file_name': file_name,
            'content': content,
            'embedding': embedding_str
        }


class WriteToAlloyDB(beam.DoFn):
    def setup(self):
        # Use 'my-omni' if running inside the same Docker network as the AlloyDB container
        # Added echo=True so you can see the SQL inserts in your terminal
        self.db_url = f"postgresql+pg8000://{USER}:{PASSWORD}@my-omni:5432/{DB_NAME}"
        self.engine = create_engine(self.db_url, echo=True)

    def process(self, element):
        with self.engine.connect() as conn:
            query = text("""
                INSERT INTO pdf_documents (file_name, content, embedding)
                VALUES (:file_name, :content, :embedding)
            """)
            conn.execute(query, {
                "file_name": element['file_name'],
                "content": element['content'],
                "embedding": element['embedding']
            })
            conn.commit()
            print(f"Successfully persisted: {element['file_name']}")


# --- Single Pipeline Definition ---
def run():
    # Ensure the ./docs directory exists and contains PDFs
    pdf_dir = "./docs"
    if not os.path.exists(pdf_dir) or not any(f.endswith('.pdf') for f in os.listdir(pdf_dir)):
        print(f"Error: No PDF files found in {pdf_dir}")
        return

    options = PipelineOptions(
        runner='DirectRunner',
        project='local-project'
    )

    with beam.Pipeline(options=options) as p:
        (
                p
                | "ListFiles" >> beam.Create([
            os.path.join(pdf_dir, f) for f in os.listdir(pdf_dir) if f.endswith(".pdf")
        ])
                | "ReadBytes" >> beam.Map(lambda path: (os.path.basename(path), open(path, "rb").read()))
                | "ProcessPDFs" >> beam.ParDo(ExtractAndEmbedDoFn())
                | "WriteToDB" >> beam.ParDo(WriteToAlloyDB())
        )


if __name__ == "__main__":
    run()