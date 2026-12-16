# Reproducible terminal demo tape for Charmbracelet VHS (https://github.com/charmbracelet/vhs)
# Regenerate with: vhs docs/demo/demo.tape

Output docs/demo/demo.gif

Set Shell "bash"
Set FontSize 14
Set Width 1100
Set Height 680
Set Theme "Catppuccin Mocha"
Set TypingSpeed 40ms

Type "docker compose up -d --build"
Enter
Sleep 4s

Type "python scripts/demo.py"
Enter
Sleep 15s

Type "curl -s http://localhost:8000/metrics | python -m json.tool"
Enter
Sleep 4s
