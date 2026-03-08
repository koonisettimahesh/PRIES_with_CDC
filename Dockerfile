FROM node:20-alpine

WORKDIR /app

# Copy package files first for better caching
COPY package*.json ./

# Install dependencies
RUN npm install

# Copy application files
COPY . .

# Create output directory and set permissions
RUN mkdir -p output && chown node:node output

# The command is provided by docker-compose, but we can set a default
CMD ["npm", "start"]
