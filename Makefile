PYTHON = python3

start:
	@for i in 1 2 3 4 5; do \
		$(PYTHON) node.py $$i & \
	done
	@echo "Started all 5 student processes"

add:
	@$(PYTHON) client.py add $(NODE) $(SONG)

delete:
	@$(PYTHON) client.py delete $(NODE) $(SONG)

pause:
	@$(PYTHON) client.py pause $(NODE)

resume:
	@$(PYTHON) client.py resume $(NODE)

killall:
	@-pkill -f "[n]ode.py" || true
	@echo "Killed all running student processes"

clean:
	@rm -f playlist_*.txt changes_*.log messages_*.log
	@echo "Deleted all log + output files"