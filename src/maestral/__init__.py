import warnings

__version__ = "2.0.0"
__author__ = "Sam Schott"
__url__ = "https://github.com/agent-smith-architect/maestral2"


# suppress Python 3.9 warning from rubicon-objc
warnings.filterwarnings("ignore", module="rubicon", category=UserWarning)
