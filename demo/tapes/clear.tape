# Clear dialog on production for a failed write_clear_wide run, with Airflow's dry run. Nothing is cleared.
Type "i"
Sleep 2s
Type "/"
Sleep 300ms
Type "write_clear_wide"
Sleep 500ms
Enter
Sleep 1s
Enter
Sleep 3s
Right
Sleep 1s
Type "x"
Sleep 3s
Screenshot @OUT@/clear.png
