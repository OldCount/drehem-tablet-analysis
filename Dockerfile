FROM python:3.12-slim

WORKDIR /app

COPY pyproject.toml README.md LICENSE ./
COPY src/ src/
COPY data/sample/ data/sample/
COPY data/thesis/README.md data/thesis/README.md
COPY web/ web/

# Editable install on purpose: drehem.config anchors the data/ and web/
# directories relative to the source checkout, which for this image is /app.
RUN pip install --no-cache-dir -e .

# Default: the full pipeline on the bundled sample (no network needed).
# For the real corpus, mount it over /app/data:
#   docker run -v /path/to/data:/app/data drehem drehem run-all
CMD ["drehem", "run-all", "--sample"]
