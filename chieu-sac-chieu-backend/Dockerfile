FROM node:22-alpine
WORKDIR /app
COPY server.js package.json ./
ENV PORT=8080 DATA_FILE=/data/content.json STATIC_DIR=/nonexistent
VOLUME /data
EXPOSE 8080
CMD ["node","server.js"]
