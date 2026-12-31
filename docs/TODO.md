# Open work

- H-7: Make sure SlateDB shuts down the workers of a failed build. In 0.18.1 a replay error
  after the workers have started can leave them polling the manifest, with no database handle
  for the caller to close. Check a failed log GET with the runtime left running, without a new
  owner to fence the old one.
