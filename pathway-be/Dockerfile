# Use a small Node image
FROM node:20-alpine

# Set the working directory
WORKDIR /usr/src/app

# Best Practice: Security
# By default, Docker runs as root. We should use the built-in 'node' user.
# First, ensure the node user has permissions for the working directory.
RUN chown -R node:node /usr/src/app

# Switch to the non-root user
USER node

# Copy package files separately to leverage Docker layer caching.
# If package.json doesn't change, this layer is cached, speeding up builds.
# We also ensure the 'node' user owns these files.
COPY --chown=node:node package*.json ./

# Install only production dependencies (Clean Install)
# Note: Ensure 'prisma' is in 'dependencies' not 'devDependencies' 
# if you are pruning dev deps here.
RUN npm ci --only=production

# Copy the rest of the application code
COPY --chown=node:node . .

# Generate the Prisma Client
# This must run after copying the source files (schema.prisma).
RUN npx prisma generate

# Set environment variables
# Using 4-space indentation for readability on multiline commands
ENV NODE_ENV=production \
    PORT=4000

# Expose port 4000 in the container
EXPOSE 4000

# Start the application
CMD ["npm", "start"]