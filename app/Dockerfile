# Streamlit dashboard for Cloud Run. Build context = app/ (gcloud run deploy --source app).
FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY . .
ENV PORT=8080
# MONGODB_URI (read-only user) comes from Secret Manager at deploy time; nothing secret in the image.
CMD streamlit run streamlit_app.py --server.port=$PORT --server.address=0.0.0.0
