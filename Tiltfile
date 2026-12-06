docker_build('cdrom-tilt', '.', dockerfile='local/Dockerfile.tilt')
docker_build('cdrom-ui-tilt', './ui', live_update=[sync('./ui/src', '/app/src')])
docker_compose('local/docker-compose.tilt.yaml')

# The UI container's port is published on the dev container's loopback
# (127.0.0.1:3000). Tilt's dashboard runs in the same container, so a
# localhost link opens the app directly from the dashboard.
dc_resource('ui', links=['http://localhost:3000'])