FROM node:22-slim

# Install ffmpeg, python3, curl, and ca-certificates (needed for audio conversion and yt-dlp)
RUN apt-get update && apt-get install -y \
    ffmpeg \
    python3 \
    curl \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# Install latest yt-dlp release binary and verify runtime versions
ARG YTDLP_CACHE_BUST=1
RUN curl -fsSL https://github.com/yt-dlp/yt-dlp/releases/latest/download/yt-dlp -o /usr/local/bin/yt-dlp \
    && chmod a+rx /usr/local/bin/yt-dlp \
    && yt-dlp --version \
    && node -v

WORKDIR /app

# Copy package files and install dependencies
COPY package*.json ./
RUN npm install --omit=dev

# Copy source code
COPY . .
RUN chmod +x ./ffmpeg 2>/dev/null || true

# Create cache and uploads dirs
RUN mkdir -p cache uploads

# Expose port (Railway sets PORT env var automatically)
EXPOSE 3000

CMD ["node", "server.js"]
