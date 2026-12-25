FROM node:22-slim

# Install ffmpeg (used solely for optional compression of user-uploaded audio files)
RUN apt-get update && apt-get install -y --no-install-recommends \
    ffmpeg \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && node -v \
    && ffmpeg -version | head -n 1

WORKDIR /app

# Copy package files and install dependencies
COPY package*.json ./
RUN npm install --omit=dev

# Copy source code
COPY . .
RUN chmod +x ./ffmpeg 2>/dev/null || true

# Create cache and uploads dirs
RUN mkdir -p cache uploads

# Default to cloud-safe playback (official YouTube IFrame Player API + user uploads)
ENV PLAYBACK_MODE=cloud_safe

# Expose port (Railway/Render sets PORT env var automatically)
EXPOSE 3000

CMD ["node", "server.js"]
